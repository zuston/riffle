//! One spill produces one immutable object: [block data][block index].
//! Only published objects are visible to readers. No bucket listing is needed.

use std::os::unix::fs::FileExt;
use std::str::FromStr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, ensure, Context, Result};
use async_trait::async_trait;
use bytes::Bytes;
use futures::{stream, StreamExt};
use log::error;
use opendal::layers::TimeoutLayer;
use opendal::{services, Buffer, Operator, Writer};
use url::Url;

use super::{Persistent, RequireBufferResponse, ResponseData, ResponseDataIndex, Store};
use crate::app_manager::application_identifier::ApplicationId;
use crate::app_manager::partition_identifier::PartitionUId;
use crate::app_manager::request_context::{
    AcquireTicketContext, PurgeDataContext, ReadingIndexViewContext, ReadingViewContext,
    RegisterAppContext, ReleaseTicketContext, WritingData, WritingViewContext,
};
use crate::app_manager::SHUFFLE_SERVER_ID;
use crate::config::{MultipartUploadOptions, ObjectStoreConfig, StorageType};
use crate::ddashmap::DDashMap;
use crate::error::WorkerError;
use crate::grpc::protobuf::uniffle::RemoteFile;
use crate::metric::TOTAL_OBJECT_USED;
use crate::raw_io::RawIO;
use crate::store::index_codec::{IndexCodec, INDEX_BLOCK_SIZE};
use crate::store::spill::hierarchy_event_bus::MAX_CONCURRENCY;

type ShuffleId = i32;
type PartitionId = i32;

enum UploadBody {
    Memory(Buffer),
    Files { data: Arc<RawIO>, index: Arc<RawIO> },
}

#[derive(Debug)]
pub struct ObjectUri {
    pub backend: StorageType,
    pub bucket: String,
    pub root: String,
}

impl FromStr for ObjectUri {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self> {
        let url = Url::parse(s).context("invalid object storage URI")?;
        let backend: StorageType = StorageType::from_str(url.scheme())?;
        let bucket = url.host_str().context("missing object storage bucket")?;
        ensure!(
            bucket
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"-._".contains(&b)),
            "invalid object storage bucket"
        );

        // Preserve the configured prefix. Url::path() would normalize dot segments,
        // encode spaces and treat '?' and '#' as URL delimiters.
        let (_, location) = s
            .split_once("://")
            .context("missing object storage scheme")?;
        let (authority, path) = location.split_once('/').unwrap_or((location, ""));
        ensure!(
            authority == bucket,
            "expected a bucket without credentials or port"
        );
        Ok(Self {
            backend,
            bucket: bucket.to_owned(),
            root: path.to_owned(),
        })
    }
}

/// Use the URI's path as the OpenDAL root. An empty path selects the bucket root.
pub fn create_operator(uri: &ObjectUri, io_timeout: Duration) -> Result<Operator> {
    let timeout = TimeoutLayer::new().with_io_timeout(io_timeout);
    match uri.backend {
        #[cfg(feature = "gcs")]
        StorageType::GCS => {
            let mut builder = services::Gcs::default().bucket(&uri.bucket).root(&uri.root);
            if let Ok(host) = std::env::var("STORAGE_EMULATOR_HOST") {
                builder = builder
                    .endpoint(host.trim_end_matches('/'))
                    .disable_config_load()
                    .disable_vm_metadata()
                    .skip_signature();
            }
            Ok(Operator::new(builder)?.layer(timeout))
        }
        #[cfg(feature = "s3")]
        StorageType::S3 => {
            let builder = services::S3::default()
                .bucket(&uri.bucket)
                .root(&uri.root)
                .endpoint(&std::env::var("AWS_ENDPOINT_URL_S3").unwrap_or_default());
            Ok(Operator::new(builder)?.layer(timeout))
        }
        backend => Err(anyhow!("Unsupported or disabled object store: {backend:?}")),
    }
}

pub struct ObjectStore {
    pub(super) backend: StorageType,
    operator: Operator,
    worker_id: String,
    next_id: AtomicU64,
    max_concurrency: usize,
    multipart_upload: MultipartUploadOptions,
    catalogs: DDashMap<ApplicationId, RemoteFileCatalog>,
}

impl ObjectStore {
    pub fn from(conf: ObjectStoreConfig) -> Self {
        Self::build(conf, create_operator)
    }

    fn build(
        conf: ObjectStoreConfig,
        create: fn(&ObjectUri, Duration) -> Result<Operator>,
    ) -> Self {
        let uri = conf
            .root
            .parse::<ObjectUri>()
            .expect("Invalid object storage root");
        let timeout = Duration::from_secs(conf.io_timeout_sec);
        let operator = create(&uri, timeout).expect("Failed to initialize object storage");
        let multipart_upload = conf.multipart_upload;
        if multipart_upload.enabled {
            let caps = operator.info().capability();
            let min = caps.write_multi_min_size().unwrap_or(1);
            let max = caps
                .write_multi_max_size()
                .unwrap_or(u64::MAX)
                .min(usize::MAX as u64);
            assert!(
                (min..=max).contains(&multipart_upload.chunk_size.as_u64()),
                "multipart_upload.chunk_size must be between {min} and {max} bytes"
            );
            assert!(
                multipart_upload.concurrency > 0,
                "multipart_upload.concurrency must be positive"
            );
        }
        Self {
            backend: uri.backend,
            operator,
            worker_id: SHUFFLE_SERVER_ID
                .get()
                .expect("Missing shuffle server ID")
                .clone(),
            next_id: AtomicU64::new(0),
            max_concurrency: conf.max_concurrency.clamp(1, MAX_CONCURRENCY),
            multipart_upload,
            catalogs: Default::default(),
        }
    }

    pub(super) fn list_remote_files(&self, uid: &PartitionUId) -> Option<Vec<RemoteFile>> {
        let catalog = self.catalogs.get(&uid.app_id)?;
        Some(catalog.list_files(uid))
    }

    fn read_chunk(raw: &RawIO, position: u64, size: usize) -> Result<Bytes> {
        let offset = raw
            .offset
            .checked_add(position)
            .context("File offset overflow")?;
        let len = (raw.length - position).min(size as u64) as usize;
        // Cloned writing contexts share the file handle. Never advance its cursor.
        let mut bytes = vec![0; len];
        raw.file
            .read_exact_at(&mut bytes, offset)
            .with_context(|| format!("Failed to read {len} bytes at offset {offset}"))?;
        Ok(Bytes::from(bytes))
    }

    fn validate_index(mut entries: Bytes, mut offset: u64, data_len: u64) -> Result<u64> {
        while !entries.is_empty() {
            let entry = IndexCodec::decode(entries.split_to(INDEX_BLOCK_SIZE))?;
            ensure!(
                entry.offset == offset as i64
                    && entry.length > 0
                    && entry.length as u64 <= data_len - offset,
                "Invalid block {} at offset {offset}",
                entry.block_id
            );
            offset += entry.length as u64;
        }
        Ok(offset)
    }

    async fn write_files(
        writer: &mut Writer,
        data: Arc<RawIO>,
        index: Arc<RawIO>,
        chunk_size: usize,
        multipart: bool,
    ) -> Result<()> {
        let mut buffered = Vec::new();
        let mut write_chunk = async |bytes: Bytes| -> Result<()> {
            if multipart {
                writer.write(bytes).await?;
            } else {
                buffered.push(bytes);
            }
            Ok(())
        };
        let data_len = data.length;
        for position in (0..data_len).step_by(chunk_size) {
            let data = Arc::clone(&data);
            let bytes =
                tokio::task::spawn_blocking(move || Self::read_chunk(&data, position, chunk_size))
                    .await??;
            write_chunk(bytes).await?;
        }

        // Read whole index entries for validation. OpenDAL handles part boundaries
        // independently, including parts that contain both data and index bytes.
        let index_chunk = (chunk_size / INDEX_BLOCK_SIZE).max(1) * INDEX_BLOCK_SIZE;
        let mut data_offset = 0u64;
        for position in (0..index.length).step_by(index_chunk) {
            let index = Arc::clone(&index);
            let (bytes, next_offset) = tokio::task::spawn_blocking(move || -> Result<_> {
                let bytes = Self::read_chunk(&index, position, index_chunk)?;
                let next_offset = Self::validate_index(bytes.clone(), data_offset, data_len)?;
                Ok((bytes, next_offset))
            })
            .await??;
            data_offset = next_offset;
            write_chunk(bytes).await?;
        }
        ensure!(
            data_offset == data_len,
            "Index covers {data_offset} of {data_len} data bytes"
        );
        if !multipart {
            // Multiple writes can trigger multipart even without an explicit part size.
            writer.write(Buffer::from(buffered)).await?;
        }
        Ok(())
    }

    async fn upload(&self, file: &RemoteFile, body: UploadBody) -> Result<()> {
        let size = file.data_length as u64 + file.index_length as u64;
        let chunk_size = self.multipart_upload.chunk_size.as_u64();
        let multipart = self.multipart_upload.enabled && size > chunk_size;
        let mut builder = self.operator.writer_with(&file.path);
        if multipart {
            let parts = size.div_ceil(chunk_size);
            builder = builder
                .chunk(chunk_size as usize)
                .concurrent(self.multipart_upload.concurrency.min(parts as usize));
        }
        let mut writer = builder.await?;

        let upload = async {
            match body {
                UploadBody::Memory(buf) => writer.write(buf).await?,
                UploadBody::Files { data, index } => {
                    // Large upload parts can be assembled from several smaller file reads.
                    let default_size = MultipartUploadOptions::default().chunk_size.as_u64();
                    let read_size = if multipart {
                        chunk_size.min(default_size)
                    } else {
                        default_size
                    };
                    Self::write_files(&mut writer, data, index, read_size as usize, multipart)
                        .await?;
                }
            }
            writer.close().await?;
            Ok::<_, anyhow::Error>(())
        };
        if let Err(err) = upload.await {
            if let Err(abort_err) = writer.abort().await {
                error!("Failed to abort upload of {}: {abort_err:#}", file.path);
            }
            return Err(err);
        }
        Ok(())
    }

    async fn delete(&self, path: &str) -> Result<()> {
        self.operator
            .delete(path)
            .await
            .with_context(|| format!("Failed to delete shuffle object {path}"))
    }
}

impl Persistent for ObjectStore {}

#[async_trait]
impl Store for ObjectStore {
    fn initialize(self: Arc<Self>) -> Result<(), WorkerError> {
        Ok(())
    }

    async fn check_health(&self) -> Result<bool> {
        Ok(true)
    }

    async fn storage_type(&self) -> StorageType {
        self.backend
    }

    async fn insert(&self, ctx: WritingViewContext) -> Result<(), WorkerError> {
        let (data_length, index_length, body) = match ctx.data_blocks {
            WritingData::RawIO { data, index } => {
                if data.length == 0 && index.length == 0 {
                    return Ok(());
                }
                if data.length == 0
                    || index.length == 0
                    || !index.length.is_multiple_of(INDEX_BLOCK_SIZE as u64)
                {
                    return Err(anyhow!(
                        "Invalid spill lengths: data={}, index={}",
                        data.length,
                        index.length
                    )
                    .into());
                }
                let data_len = i64::try_from(data.length).context("Data file too large")?;
                let index_len = i64::try_from(index.length).context("Index file too large")?;
                (data_len, index_len, UploadBody::Files { data, index })
            }
            blocks => {
                let blocks = blocks.as_persistent_blocks();
                if blocks.is_empty() {
                    return Ok(());
                }
                let format = self.as_format(blocks, 0)?;
                let index_len = format.index.len() as i64;
                let mut chunks = format.data.always_bytes();
                chunks.push(format.index.freeze());
                (
                    format.len as i64,
                    index_len,
                    UploadBody::Memory(Buffer::from(chunks)),
                )
            }
        };

        let uid = &ctx.uid;
        let object_id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let partition = uid.partition_id;
        let file = RemoteFile {
            path: format!(
                "{}/{}/{partition}-{partition}/{}_{object_id}.rfl",
                uid.app_id, uid.shuffle_id, self.worker_id
            ),
            data_length,
            index_length,
        };
        self.upload(&file, body)
            .await
            .with_context(|| format!("Failed to upload {}", file.path))?;

        let Some(catalog) = self.catalogs.get(&uid.app_id) else {
            if let Err(err) = self.delete(&file.path).await {
                error!("{err:#}");
            }
            return Err(WorkerError::APP_HAS_BEEN_PURGED);
        };
        ctx.app_stats.inc_object(file.data_length as u64);
        TOTAL_OBJECT_USED.inc_by(file.data_length as u64);
        catalog.publish(uid, file);
        Ok(())
    }

    async fn get_data(&self, _: ReadingViewContext) -> Result<ResponseData, WorkerError> {
        Err(anyhow!("Object data is read directly from object storage").into())
    }

    async fn get_index(
        &self,
        _: ReadingIndexViewContext,
    ) -> Result<ResponseDataIndex, WorkerError> {
        // Without a local disk the local index probe reaches this store. There are no
        // local blocks, so the reader can proceed to listRemoteFileSet.
        Ok(ResponseDataIndex::Local(Default::default()))
    }

    async fn purge(&self, ctx: &PurgeDataContext) -> Result<()> {
        let (app_id, shuffle_id) = ctx.extract();
        let partitions = match shuffle_id {
            Some(id) => self
                .catalogs
                .get(&app_id)
                .map(|catalog| catalog.remove_shuffle(id)),
            None => self
                .catalogs
                .remove(&app_id)
                .map(|(_, catalog)| catalog.into_partitions()),
        };
        let Some(partitions) = partitions else {
            return Ok(());
        };
        let mut deletes = stream::iter(partitions.into_iter().flatten())
            .map(|file| async move {
                self.delete(&file.path).await?;
                ctx.app_stats.dec_object(file.data_length as u64);
                Ok(())
            })
            .buffer_unordered(self.max_concurrency);
        // Finish the batch even if one deletion fails.
        let mut result = Ok(());
        while let Some(deleted) = deletes.next().await {
            result = result.and(deleted);
        }
        result
    }

    fn register_app(&self, ctx: RegisterAppContext) -> Result<()> {
        let app_id = ApplicationId::from(ctx.app_id.as_str());
        self.catalogs.entry(app_id).or_default();
        Ok(())
    }

    async fn acquire_ticket(
        &self,
        _: AcquireTicketContext,
    ) -> Result<RequireBufferResponse, WorkerError> {
        Err(anyhow!("Tickets are managed by MemoryStore").into())
    }

    async fn release_ticket(&self, _: ReleaseTicketContext) -> Result<i64, WorkerError> {
        Err(anyhow!("Tickets are managed by MemoryStore").into())
    }
}

#[derive(Default)]
struct RemoteFileCatalog {
    files: DDashMap<(ShuffleId, PartitionId), Vec<RemoteFile>>,
}

impl RemoteFileCatalog {
    fn publish(&self, uid: &PartitionUId, file: RemoteFile) {
        self.files
            .entry((uid.shuffle_id, uid.partition_id))
            .or_default()
            .push(file);
    }

    fn list_files(&self, uid: &PartitionUId) -> Vec<RemoteFile> {
        self.files
            .get(&(uid.shuffle_id, uid.partition_id))
            .map(|files| files.clone())
            .unwrap_or_default()
    }

    fn remove_shuffle(&self, shuffle_id: ShuffleId) -> Vec<Vec<RemoteFile>> {
        let mut partitions = Vec::new();
        self.files.retain(|(id, _), files| {
            if *id != shuffle_id {
                return true;
            }
            partitions.push(std::mem::take(files));
            false
        });
        partitions
    }

    fn into_partitions(self) -> Vec<Vec<RemoteFile>> {
        self.files
            .into_inner()
            .into_iter()
            .map(|(_, files)| files)
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::app_manager::app_stats::AppStats;
    use crate::app_manager::purge_event::PurgeReason;
    use crate::store::index_codec::{IndexCodec, INDEX_BLOCK_SIZE};
    use crate::store::Block;
    use bytes::Bytes;

    const ROOT: &str = if cfg!(feature = "s3") {
        "s3://test-bucket"
    } else {
        "gs://test-bucket"
    };

    #[test]
    fn object_uri_tests() -> Result<()> {
        // 1. legal cases
        for (scheme, backend) in [
            ("gs", StorageType::GCS),
            ("gcs", StorageType::GCS),
            ("GCS", StorageType::GCS),
            ("s3", StorageType::S3),
            ("S3", StorageType::S3),
        ] {
            let root = format!("{scheme}://my.bucket-1");
            for suffix in ["", "/", "/shuffle/", "/a b/../data/part.rfl"] {
                let uri = format!("{root}{suffix}").parse::<ObjectUri>()?;
                assert_eq!(uri.backend, backend);
                assert_eq!(uri.bucket, "my.bucket-1");
                assert_eq!(uri.root, suffix.strip_prefix('/').unwrap_or(suffix));
            }
        }

        // 2. illegal cases
        for uri in [
            "missing-scheme/key",
            "hdfs://bucket/key",
            "gs:///key",
            "s3://bucket!name/key",
            "gs://user@bucket/key",
            "s3://bucket:9000/key",
            "gs://bucket?query/key",
        ] {
            assert!(uri.parse::<ObjectUri>().is_err(), "accepted {uri}");
        }

        Ok(())
    }

    fn memory_store(app_id: &ApplicationId, root: &str) -> Result<ObjectStore> {
        SHUFFLE_SERVER_ID.get_or_init(|| "10.0.0.1-19999".to_owned());
        let conf = ObjectStoreConfig {
            root: root.to_owned(),
            max_concurrency: 2,
            io_timeout_sec: 120,
            multipart_upload: Default::default(),
        };
        // Keep the URI parsing and OpenDAL root normalization independent of cloud credentials.
        let store = ObjectStore::build(conf, |uri, _| {
            Ok(Operator::new(services::Memory::default().root(&uri.root))?)
        });
        store.register_app(RegisterAppContext {
            app_id: app_id.to_string(),
            app_config_options: Default::default(),
        })?;
        Ok(store)
    }

    fn block(block_id: i64, data: &'static [u8]) -> Block {
        Block {
            block_id,
            length: data.len() as i32,
            uncompress_length: data.len() as i32,
            crc: crc32fast::hash(data) as i64,
            data: Bytes::from_static(data),
            task_attempt_id: block_id + 10,
        }
    }

    #[tokio::test]
    async fn write_read_test() -> Result<()> {
        let app_id = ApplicationId::mock();
        let root = format!("{ROOT}/shuffle/");
        let store = memory_store(&app_id, &root)?;
        let expected = if cfg!(feature = "s3") {
            StorageType::S3
        } else {
            StorageType::GCS
        };
        assert_eq!(store.storage_type().await, expected);
        let uid = PartitionUId::new(&app_id, 1, 2);
        let stats = AppStats::default();
        assert!(store.list_remote_files(&uid).unwrap().is_empty());

        let blocks = vec![block(1, b"abc"), block(2, b"defgh")];
        store
            .insert(WritingViewContext::new(
                uid.clone(),
                blocks.clone(),
                stats.clone(),
            ))
            .await?;
        let files = store.list_remote_files(&uid).unwrap();
        assert_eq!(files.len(), 1);
        let file = &files[0];
        let key = file.path.as_str();
        assert_eq!(key, format!("{app_id}/1/2-2/{}_0.rfl", store.worker_id));
        assert_eq!(file.data_length, 8);
        assert_eq!(file.index_length as usize, blocks.len() * INDEX_BLOCK_SIZE);
        assert_eq!(stats.snapshot().object_bytes, 8);

        let ResponseDataIndex::Local(local) = store
            .get_index(ReadingIndexViewContext {
                partition_id: uid.clone(),
            })
            .await?;
        assert_eq!(local.data_file_len, 0);
        assert_eq!(local.index_data.len(), 0);

        // Readers fetch the trailing index first, then the ranges it describes.
        let mut index = store
            .operator
            .read_with(key)
            .range(file.data_length as u64..)
            .await?
            .to_bytes();
        assert_eq!(index.len() as i64, file.index_length);
        let mut offset = 0;
        for block in blocks {
            let entry = IndexCodec::decode(index.split_to(INDEX_BLOCK_SIZE))?;
            assert_eq!(entry.offset, offset);
            assert_eq!(entry.length, block.length);
            assert_eq!(entry.uncompress_length, block.uncompress_length);
            assert_eq!(entry.block_id, block.block_id);
            assert_eq!(entry.task_attempt_id, block.task_attempt_id);
            assert_eq!(entry.crc, block.crc);

            let start = entry.offset as u64;
            let data = store
                .operator
                .read_with(key)
                .range(start..start + entry.length as u64)
                .await?;
            assert_eq!(data.to_bytes(), block.data);
            offset += block.length as i64;
        }

        let reason = PurgeReason::APP_LEVEL_EXPLICIT_UNREGISTER(app_id);
        store
            .purge(&PurgeDataContext::new(&reason, stats.clone()))
            .await?;
        assert!(store.list_remote_files(&uid).is_none());
        assert!(!store.operator.exists(key).await?);
        assert_eq!(stats.snapshot().object_bytes, 0);
        Ok(())
    }

    #[cfg(feature = "s3-test")]
    #[tokio::test]
    async fn s3_multipart_write_read_test() -> Result<()> {
        let config = fakes3::Config::default();
        let server = fakes3::Server::start(config.clone()).await?;
        let uri = ROOT.parse::<ObjectUri>()?;
        server.create_bucket(&uri.bucket)?;
        let s3 = services::S3::default()
            .bucket(&uri.bucket)
            .endpoint(&server.endpoint())
            .region("us-east-1")
            .access_key_id(&config.access_key)
            .secret_access_key(&config.secret_key)
            .disable_config_load()
            .disable_ec2_metadata();

        let app_id = ApplicationId::mock();
        let uid = PartitionUId::new(&app_id, 1, 2);
        let chunk_size = bytesize::ByteSize::mib(5);
        let store = ObjectStore {
            operator: Operator::new(s3)?,
            multipart_upload: MultipartUploadOptions {
                enabled: true,
                chunk_size,
                concurrency: 2,
            },
            ..memory_store(&app_id, ROOT)?
        };

        // Split the block across parts 1 and 2, and the index entry across parts 2 and 3.
        let chunk = chunk_size.as_u64() as usize;
        let half = INDEX_BLOCK_SIZE / 2;
        let len = 2 * chunk - half;
        let data: Bytes = (0..len).map(|i| (i % 251) as u8).collect();
        let block = Block {
            block_id: 1,
            length: len as i32,
            uncompress_length: len as i32,
            crc: crc32fast::hash(&data) as i64,
            task_attempt_id: 11,
            data: data.clone(),
        };
        store
            .insert(WritingViewContext::new(
                uid.clone(),
                vec![block],
                AppStats::default(),
            ))
            .await?;

        let (parts, _) = server.requests(&fakes3::RequestFilter {
            operation: Some("UploadPart".into()),
            ..Default::default()
        });
        let mut sizes: Vec<_> = parts.iter().map(|part| part.bytes_in as usize).collect();
        sizes.sort_unstable();
        assert_eq!(sizes, [half, chunk, chunk]);

        let files = store.list_remote_files(&uid).unwrap();
        assert_eq!(files.len(), 1);
        let file = &files[0];
        assert_eq!(file.data_length, len as i64);
        assert_eq!(file.index_length, INDEX_BLOCK_SIZE as i64);
        let index = store
            .operator
            .read_with(&file.path)
            .range(file.data_length as u64..)
            .await?;
        assert_eq!(index.len(), INDEX_BLOCK_SIZE);
        let entry = IndexCodec::decode(index.to_bytes())?;
        assert_eq!(entry.block_id, 1);
        assert_eq!(entry.offset, 0);
        assert_eq!(entry.length, len as i32);
        assert_eq!(entry.uncompress_length, len as i32);
        assert_eq!(entry.task_attempt_id, 11);
        let actual = store
            .operator
            .read_with(&file.path)
            .range(0..entry.length as u64)
            .await?
            .to_bytes();
        assert_eq!(crc32fast::hash(&actual) as i64, entry.crc);
        assert!(
            actual == data,
            "multipart data differs from the original block"
        );
        server.shutdown().await;
        Ok(())
    }

    #[cfg(feature = "s3-test")]
    #[tokio::test]
    async fn s3_raw_io_concurrent_multipart_write_read_test() -> Result<()> {
        use crate::store::index_codec::IndexBlock;
        use bytes::BytesMut;
        use opendal::raw::ServiceOperation;
        use opendal::{HttpBody, HttpTransport, HttpTransporter};
        use std::sync::atomic::AtomicUsize;
        use tokio::sync::Barrier;
        use tonic::codegen::http::{Request, Response};

        struct PartMonitor {
            inner: HttpTransporter,
            first_pair: Barrier,
            started: AtomicUsize,
            active: AtomicUsize,
            peak: Arc<AtomicUsize>,
        }

        impl HttpTransport for PartMonitor {
            async fn fetch(&self, req: Request<Buffer>) -> opendal::Result<Response<HttpBody>> {
                if req.extensions().get::<ServiceOperation>()
                    != Some(&ServiceOperation("UploadPart"))
                {
                    return self.inner.fetch(req).await;
                }
                let active = self.active.fetch_add(1, Ordering::Relaxed) + 1;
                self.peak.fetch_max(active, Ordering::Relaxed);
                // Require overlapping requests even when fakes3 can finish a part immediately.
                if self.started.fetch_add(1, Ordering::Relaxed) < 2 {
                    self.first_pair.wait().await;
                }
                let result = self.inner.fetch(req).await;
                self.active.fetch_sub(1, Ordering::Relaxed);
                result
            }
        }

        let config = fakes3::Config::default();
        let server = fakes3::Server::start(config.clone()).await?;
        let uri = ROOT.parse::<ObjectUri>()?;
        server.create_bucket(&uri.bucket)?;
        let s3 = services::S3::default()
            .bucket(&uri.bucket)
            .endpoint(&server.endpoint())
            .region("us-east-1")
            .access_key_id(&config.access_key)
            .secret_access_key(&config.secret_key)
            .disable_config_load()
            .disable_ec2_metadata();
        let operator = Operator::new(s3)?;
        let peak = Arc::new(AtomicUsize::new(0));
        let transport = HttpTransporter::new(PartMonitor {
            inner: operator.context().http_transport().clone(),
            first_pair: Barrier::new(2),
            started: AtomicUsize::new(0),
            active: AtomicUsize::new(0),
            peak: peak.clone(),
        });
        let context = operator.context().with_http_transport(transport);
        let app_id = ApplicationId::mock();
        let uid = PartitionUId::new(&app_id, 1, 2);
        let chunk_size = bytesize::ByteSize::mib(5);
        let store = ObjectStore {
            operator: operator.with_context(context),
            multipart_upload: MultipartUploadOptions {
                enabled: true,
                chunk_size,
                concurrency: 2,
            },
            ..memory_store(&app_id, ROOT)?
        };

        // Both committed ranges exclude a prefix and padding. The index straddles parts 4 and 5.
        let chunk = chunk_size.as_u64() as usize;
        let half = INDEX_BLOCK_SIZE / 2;
        let len = 4 * chunk - half;
        let data_file = tempfile::tempfile()?;
        let data_offset = 17;
        let mut crc = crc32fast::Hasher::new();
        for (i, start) in (0..len).step_by(chunk).enumerate() {
            let bytes = vec![i as u8 + 1; chunk.min(len - start)];
            data_file.write_all_at(&bytes, data_offset + start as u64)?;
            crc.update(&bytes);
        }
        data_file.set_len(data_offset + len as u64 + 4096)?;
        let expected_crc = crc.finalize();
        let mut index = BytesMut::with_capacity(INDEX_BLOCK_SIZE);
        IndexCodec::encode(
            &IndexBlock {
                offset: 0,
                length: len as i32,
                uncompress_length: len as i32,
                crc: expected_crc as i64,
                block_id: 1,
                task_attempt_id: 11,
            },
            &mut index,
        )?;
        let index_file = tempfile::tempfile()?;
        let index_offset = 7;
        index_file.write_all_at(&index, index_offset)?;
        index_file.set_len(index_offset + index.len() as u64 + 4096)?;

        let ctx = WritingViewContext {
            uid: uid.clone(),
            data_blocks: WritingData::RawIO {
                data: Arc::new(RawIO::new(data_file, data_offset, len as u64)),
                index: Arc::new(RawIO::new(index_file, index_offset, index.len() as u64)),
            },
            data_size: len as u64,
            app_stats: AppStats::default(),
        };
        tokio::time::timeout(Duration::from_secs(30), store.insert(ctx))
            .await
            .context("Timed out waiting for concurrent RawIO multipart upload")??;
        assert_eq!(peak.load(Ordering::Relaxed), 2);
        let (parts, _) = server.requests(&fakes3::RequestFilter {
            operation: Some("UploadPart".into()),
            ..Default::default()
        });
        let mut sizes: Vec<_> = parts.iter().map(|part| part.bytes_in as usize).collect();
        sizes.sort_unstable();
        assert_eq!(sizes, [half, chunk, chunk, chunk, chunk]);

        let files = store.list_remote_files(&uid).unwrap();
        assert_eq!(files.len(), 1);
        let file = &files[0];
        assert_eq!(file.data_length, len as i64);
        assert_eq!(file.index_length, INDEX_BLOCK_SIZE as i64);
        let data = store
            .operator
            .read_with(&file.path)
            .range(..len as u64)
            .await?;
        let mut actual_crc = crc32fast::Hasher::new();
        for bytes in data {
            actual_crc.update(&bytes);
        }
        assert_eq!(actual_crc.finalize(), expected_crc);
        let actual_index = store
            .operator
            .read_with(&file.path)
            .range(len as u64..)
            .await?;
        assert_eq!(actual_index.to_bytes(), index.freeze());
        server.shutdown().await;
        Ok(())
    }
}
