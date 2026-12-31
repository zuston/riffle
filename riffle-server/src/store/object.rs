//! One memory spill produces one immutable object: [block data][block index].
//! Only published objects are visible to readers. No bucket listing is needed.

use std::str::FromStr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, ensure, Context, Result};
use async_trait::async_trait;
use futures::{stream, StreamExt};
use log::{error, warn};
use opendal::layers::TimeoutLayer;
use opendal::{services, Buffer, Operator};
use url::Url;

use super::{Persistent, RequireBufferResponse, ResponseData, ResponseDataIndex, Store};
use crate::app_manager::application_identifier::ApplicationId;
use crate::app_manager::partition_identifier::PartitionUId;
use crate::app_manager::request_context::{
    AcquireTicketContext, PurgeDataContext, ReadingIndexViewContext, ReadingViewContext,
    RegisterAppContext, ReleaseTicketContext, WritingViewContext,
};
use crate::app_manager::SHUFFLE_SERVER_ID;
use crate::config::{MultipartUploadOptions, ObjectStoreConfig, StorageType};
use crate::ddashmap::DDashMap;
use crate::error::WorkerError;
use crate::grpc::protobuf::uniffle::RemoteFile;
use crate::metric::TOTAL_OBJECT_USED;
use crate::store::spill::hierarchy_event_bus::MAX_CONCURRENCY;

type ShuffleId = i32;
type PartitionId = i32;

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
                    .allow_anonymous();
            }
            Ok(Operator::new(builder)?.layer(timeout).finish())
        }
        #[cfg(feature = "s3")]
        StorageType::S3 => {
            let builder = services::S3::default()
                .bucket(&uri.bucket)
                .root(&uri.root)
                .endpoint(&std::env::var("AWS_ENDPOINT_URL_S3").unwrap_or_default());
            Ok(Operator::new(builder)?.layer(timeout).finish())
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
        let mut multipart_upload = conf.multipart_upload;
        if multipart_upload.enabled {
            let caps = operator.info().full_capability();
            let min = caps.write_multi_min_size.unwrap_or(1) as u64;
            let max = caps.write_multi_max_size.unwrap_or(usize::MAX) as u64;
            assert!(
                (min..=max).contains(&multipart_upload.chunk_size.as_u64()),
                "multipart_upload.chunk_size must be between {min} and {max} bytes"
            );
            assert!(
                multipart_upload.concurrency > 0,
                "multipart_upload.concurrency must be positive"
            );
            // OpenDAL 0.53.3 leaves the GCS root unescaped on multipart initiation.
            if uri.backend == StorageType::GCS
                && opendal::raw::percent_encode_path(&uri.root) != uri.root
            {
                warn!("Disabling multipart uploads because the GCS root requires URL escaping");
                multipart_upload.enabled = false;
            }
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

    async fn upload(&self, path: &str, body: Buffer) -> opendal::Result<()> {
        let chunk_size = self.multipart_upload.chunk_size.as_u64() as usize;
        if !self.multipart_upload.enabled || body.len() <= chunk_size {
            self.operator.write(path, body).await?;
            return Ok(());
        }

        let parts = body.len().div_ceil(chunk_size);
        let mut writer = self
            .operator
            .writer_with(path)
            .chunk(chunk_size)
            .concurrent(self.multipart_upload.concurrency.min(parts))
            .await?;

        let upload = async {
            writer.write(body).await?;
            writer.close().await
        };
        if let Err(err) = upload.await {
            if let Err(abort_err) = writer.abort().await {
                error!("Failed to abort upload of {path}: {abort_err:#}");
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
        let blocks = ctx.data_blocks.as_persistent_blocks();
        if blocks.is_empty() {
            return Ok(());
        }

        let uid = &ctx.uid;
        let format = self.as_format(blocks, 0)?;
        let object_id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let partition = uid.partition_id;
        let file = RemoteFile {
            path: format!(
                "{}/{}/{partition}-{partition}/{}_{object_id}.rfl",
                uid.app_id, uid.shuffle_id, self.worker_id
            ),
            data_length: format.len as i64,
            index_length: format.index.len() as i64,
        };
        // OpenDAL accepts a chain of Bytes, so the spill needs no contiguous
        // copy of the partition and no intermediate file.
        let mut chunks = format.data.always_bytes();
        chunks.push(format.index.freeze());
        self.upload(&file.path, Buffer::from(chunks))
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
            Ok(Operator::new(services::Memory::default().root(&uri.root))?.finish())
        });
        store.register_app(RegisterAppContext {
            app_id: app_id.to_string(),
            app_config_options: Default::default(),
        })?;
        Ok(store)
    }

    fn block(block_id: i64, data: impl Into<Bytes>) -> Block {
        let data = data.into();
        Block {
            block_id,
            length: data.len() as i32,
            uncompress_length: data.len() as i32,
            crc: crc32fast::hash(&data) as i64,
            data,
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

        let blocks = vec![block(1, "abc"), block(2, "defgh")];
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

        assert_blocks(&store.operator, file, &blocks).await?;

        let reason = PurgeReason::APP_LEVEL_EXPLICIT_UNREGISTER(app_id);
        store
            .purge(&PurgeDataContext::new(&reason, stats.clone()))
            .await?;
        assert!(store.list_remote_files(&uid).is_none());
        assert!(!store.operator.exists(key).await?);
        assert_eq!(stats.snapshot().object_bytes, 0);
        Ok(())
    }

    // Readers fetch the trailing index first, then the ranges it describes.
    async fn assert_blocks(operator: &Operator, file: &RemoteFile, blocks: &[Block]) -> Result<()> {
        let mut index = operator
            .read_with(&file.path)
            .range(file.data_length as u64..)
            .await?
            .to_bytes();
        assert_eq!(index.len() as i64, file.index_length);
        assert_eq!(index.len(), blocks.len() * INDEX_BLOCK_SIZE);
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
            let data = operator
                .read_with(&file.path)
                .range(start..start + entry.length as u64)
                .await?;
            assert!(
                data.to_bytes() == block.data,
                "block {} differs",
                block.block_id
            );
            offset += block.length as i64;
        }
        assert_eq!(offset, file.data_length);
        Ok(())
    }

    #[cfg(feature = "s3")]
    mod s3 {
        use super::*;
        use opendal::raw::{BytesRange, HttpBody, HttpClient, HttpFetch};
        use parking_lot::Mutex;
        use std::collections::BTreeMap;
        use std::sync::OnceLock;
        use tonic::codegen::http::{Method, Request, Response};

        // One multipart upload. Keep the real OpenDAL S3 writer and reader in the loop.
        #[derive(Default)]
        struct FakeS3 {
            parts: Mutex<BTreeMap<usize, Bytes>>,
            object: OnceLock<(String, Buffer)>,
        }

        impl HttpFetch for FakeS3 {
            async fn fetch(&self, req: Request<Buffer>) -> opendal::Result<Response<HttpBody>> {
                let (req, body) = req.into_parts();
                let query =
                    url::form_urlencoded::parse(req.uri.query().unwrap_or_default().as_bytes())
                        .collect::<BTreeMap<_, _>>();
                let mut response = Response::builder();
                let data = match req.method {
                    Method::POST if query.contains_key("uploads") => {
                        "<InitiateMultipartUploadResult><UploadId>test</UploadId></InitiateMultipartUploadResult>".into()
                    }
                    Method::PUT if query.contains_key("partNumber") => {
                        assert_eq!(query["uploadId"], "test");
                        let part = query["partNumber"].parse::<usize>().unwrap();
                        self.parts.lock().insert(part, body.to_bytes());
                        response = response.header("etag", format!("part-{part}"));
                        Buffer::new()
                    }
                    Method::POST if query.contains_key("uploadId") => {
                        assert_eq!(query["uploadId"], "test");
                        // Concurrent PUTs may arrive out of order.
                        let object = self.parts.lock().values().cloned().collect();
                        self.object.set((req.uri.path().to_owned(), object)).unwrap();
                        "<CompleteMultipartUploadResult><ETag>done</ETag></CompleteMultipartUploadResult>".into()
                    }
                    Method::GET => {
                        let (path, object) = self.object.get().expect("GET before completion");
                        assert_eq!(req.uri.path(), path);
                        let range: BytesRange = req.headers["range"].to_str().unwrap().parse()?;
                        let start = range.offset() as usize;
                        let end = range.size().map_or(object.len(), |len| start + len as usize);
                        response = response.status(206);
                        object.slice(start..end)
                    }
                    _ => panic!("unexpected S3 request: {} {}", req.method, req.uri),
                };
                Ok(response
                    .body(HttpBody::new(stream::iter([Ok(data)]), None))
                    .unwrap())
            }
        }

        #[tokio::test]
        async fn multipart_write_read() -> Result<()> {
            SHUFFLE_SERVER_ID.get_or_init(|| "10.0.0.1-19999".to_owned());
            let conf: ObjectStoreConfig = toml::from_str(
                r#"
                root = "s3://test-bucket/shuffle"
                [multipart_upload]
                enabled = true
                chunk_size = "5MiB"
                concurrency = 2
            "#,
            )?;
            let store = ObjectStore::build(conf, |uri, _| {
                let builder = services::S3::default()
                    .bucket(&uri.bucket)
                    .root(&uri.root)
                    .region("us-east-1")
                    .disable_config_load()
                    .disable_ec2_metadata()
                    .allow_anonymous();
                Ok(Operator::new(builder)?.finish())
            });
            let s3 = Arc::new(FakeS3::default());
            store
                .operator
                .update_http_client(|_| HttpClient::with(s3.clone()));
            let app_id = ApplicationId::mock();
            store.register_app(RegisterAppContext {
                app_id: app_id.to_string(),
                app_config_options: Default::default(),
            })?;
            let uid = PartitionUId::new(&app_id, 1, 2);

            // The first part splits block 1. The second splits its index entry in half.
            let chunk = 5 * 1024 * 1024;
            let half = INDEX_BLOCK_SIZE / 2;
            let blocks = vec![
                block(1, vec![0x11; chunk + 1]),
                block(2, vec![0x22; chunk - 1 - half]),
            ];
            store
                .insert(WritingViewContext::new(
                    uid.clone(),
                    blocks.clone(),
                    AppStats::default(),
                ))
                .await?;
            let parts: Vec<_> = s3
                .parts
                .lock()
                .iter()
                .map(|(&id, data)| (id, data.len()))
                .collect();
            assert_eq!(
                parts,
                [(1, chunk), (2, chunk), (3, half + INDEX_BLOCK_SIZE)]
            );
            let files = store.list_remote_files(&uid).unwrap();
            assert_eq!(files.len(), 1);
            assert_blocks(&store.operator, &files[0], &blocks).await
        }
    }
}
