//! One memory spill produces one immutable object: [block data][block index].
//! Only published objects are visible to readers. No bucket listing is needed.

use std::str::FromStr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, ensure, Context, Result};
use async_trait::async_trait;
use futures::{stream, StreamExt};
use log::error;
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
use crate::config::{ObjectStoreConfig, StorageType};
use crate::ddashmap::DDashMap;
use crate::error::WorkerError;
use crate::grpc::protobuf::uniffle::RemoteFile;
use crate::store::spill::hierarchy_event_bus::MAX_CONCURRENCY;

type ShuffleId = i32;
type PartitionId = i32;

#[derive(Debug)]
pub struct ObjectUri {
    pub backend: StorageType,
    pub bucket: String,
    /// Raw OpenDAL key or root prefix, empty for a bucket-only URI.
    pub path: String,
}

impl FromStr for ObjectUri {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self> {
        let url = Url::parse(s).context("invalid object storage URI")?;
        let backend = match url.scheme() {
            "gs" | "gcs" => StorageType::GCS,
            "s3" => StorageType::S3,
            scheme => return Err(anyhow!("unsupported object storage scheme: {scheme}")),
        };
        let bucket = url.host_str().context("missing object storage bucket")?;
        ensure!(
            bucket
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"-._".contains(&b)),
            "invalid object storage bucket"
        );

        // Workers append raw keys. Url::path() would normalize dot segments,
        // encode spaces and treat '?' and '#' as URL delimiters.
        let location = s
            .split_once("://")
            .context("missing object storage scheme")?
            .1;
        let (authority, path) = location.split_once('/').unwrap_or((location, ""));
        ensure!(
            authority == bucket,
            "expected a bucket without credentials or port"
        );
        Ok(Self {
            backend,
            bucket: bucket.to_owned(),
            path: path.to_owned(),
        })
    }
}

/// Use the URI's path as the OpenDAL root. An empty path selects the bucket root.
pub fn create_operator(uri: &ObjectUri, io_timeout: Duration) -> Result<Operator> {
    let timeout = TimeoutLayer::new().with_io_timeout(io_timeout);
    match uri.backend {
        #[cfg(feature = "gcs")]
        StorageType::GCS => {
            let mut builder = services::Gcs::default().bucket(&uri.bucket).root(&uri.path);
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
                .root(&uri.path)
                .endpoint(&std::env::var("AWS_ENDPOINT_URL_S3").unwrap_or_default());
            Ok(Operator::new(builder)?.layer(timeout).finish())
        }
        backend => Err(anyhow!("Unsupported or disabled object store: {backend:?}")),
    }
}

pub struct ObjectStore {
    pub(super) backend: StorageType,
    operator: Operator,
    uri_prefix: String,
    worker_id: String,
    next_id: AtomicU64,
    max_concurrency: usize,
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
        let root = conf.root.trim_end_matches('/');
        let uri = root
            .parse::<ObjectUri>()
            .expect("Invalid object storage root");
        let timeout = Duration::from_secs(conf.io_timeout_sec);
        let operator = create(&uri, timeout).expect("Failed to initialize object storage");
        let origin = root[..root.len() - uri.path.len()].trim_end_matches('/');
        Self {
            // OpenDAL normalizes its root to "/" or "/prefix/".
            uri_prefix: format!("{origin}{}", operator.info().root()),
            backend: uri.backend,
            operator,
            worker_id: SHUFFLE_SERVER_ID
                .get()
                .expect("Missing shuffle server ID")
                .clone(),
            next_id: AtomicU64::new(0),
            max_concurrency: conf.max_concurrency.clamp(1, MAX_CONCURRENCY),
            catalogs: Default::default(),
        }
    }

    pub(super) fn list_remote_files(&self, uid: &PartitionUId) -> Option<Vec<RemoteFile>> {
        let catalog = self.catalogs.get(&uid.app_id)?;
        Some(catalog.list_files(uid, &self.uri_prefix))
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
        let file = StoredObject {
            key: format!(
                "{}/{}/{partition}-{partition}/{}_{object_id}.rfl",
                uid.app_id, uid.shuffle_id, self.worker_id
            ),
            data_length: format.len,
            index_length: format.index.len(),
        };
        // OpenDAL accepts a chain of Bytes, so the spill needs no contiguous
        // copy of the partition and no intermediate file.
        let mut chunks = format.data.always_bytes();
        chunks.push(format.index.freeze());
        self.operator
            .write(&file.key, Buffer::from(chunks))
            .await
            .with_context(|| format!("Failed to upload {}", file.key))?;

        let Some(catalog) = self.catalogs.get(&uid.app_id) else {
            if let Err(err) = self.delete(&file.key).await {
                error!("{err:#}");
            }
            return Err(WorkerError::APP_HAS_BEEN_PURGED);
        };
        ctx.app_stats.inc_object(file.data_length as u64);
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
                self.delete(&file.key).await?;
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

struct StoredObject {
    key: String,
    data_length: usize,
    index_length: usize,
}

#[derive(Default)]
struct RemoteFileCatalog {
    files: DDashMap<(ShuffleId, PartitionId), Vec<StoredObject>>,
}

impl RemoteFileCatalog {
    fn publish(&self, uid: &PartitionUId, file: StoredObject) {
        self.files
            .entry((uid.shuffle_id, uid.partition_id))
            .or_default()
            .push(file);
    }

    fn list_files(&self, uid: &PartitionUId, uri_prefix: &str) -> Vec<RemoteFile> {
        let Some(files) = self.files.get(&(uid.shuffle_id, uid.partition_id)) else {
            return vec![];
        };
        files
            .iter()
            .map(|file| RemoteFile {
                path: format!("{uri_prefix}{}", file.key),
                data_length: file.data_length as i64,
                index_length: file.index_length as i64,
            })
            .collect()
    }

    fn remove_shuffle(&self, shuffle_id: ShuffleId) -> Vec<Vec<StoredObject>> {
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

    fn into_partitions(self) -> Vec<Vec<StoredObject>> {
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
    fn parses_bucket_roots_and_preserves_object_keys() -> Result<()> {
        for (scheme, backend) in [
            ("gs", StorageType::GCS),
            ("GCS", StorageType::GCS),
            ("s3", StorageType::S3),
            ("S3", StorageType::S3),
        ] {
            let root = format!("{scheme}://my.bucket-1");
            for suffix in ["", "/", "/shuffle/", "/a b/../数据/%2F?version#part.rfl"] {
                let uri = format!("{root}{suffix}").parse::<ObjectUri>()?;
                assert_eq!(uri.backend, backend);
                assert_eq!(uri.bucket, "my.bucket-1");
                assert_eq!(uri.path, suffix.strip_prefix('/').unwrap_or(suffix));
            }
        }
        Ok(())
    }

    #[test]
    fn rejects_invalid_object_uris() {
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
    }

    fn memory_store(app_id: &ApplicationId, root: &str) -> Result<ObjectStore> {
        SHUFFLE_SERVER_ID.get_or_init(|| "10.0.0.1-19999".to_owned());
        let conf = ObjectStoreConfig {
            root: root.to_owned(),
            max_concurrency: 2,
            io_timeout_sec: 120,
        };
        // Keep the URI parsing and OpenDAL root normalization independent of cloud credentials.
        let store = ObjectStore::build(conf, |uri, _| {
            Ok(Operator::new(services::Memory::default().root(&uri.path))?.finish())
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
    async fn read_spilled_blocks_by_index_and_purge_app() -> Result<()> {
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
        let key = file.path.strip_prefix(&root).unwrap();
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

    #[tokio::test]
    async fn purge_shuffle_only_deletes_its_own_spills() -> Result<()> {
        let app_id = ApplicationId::mock();
        let store = memory_store(&app_id, ROOT)?;
        let uid = PartitionUId::new(&app_id, 1, 0);
        let other = PartitionUId::new(&app_id, 2, 0);
        let stats = AppStats::default();
        for (partition, id) in [(&uid, 1), (&uid, 2), (&other, 3)] {
            store
                .insert(WritingViewContext::new(
                    partition.clone(),
                    vec![block(id, b"data")],
                    stats.clone(),
                ))
                .await?;
        }
        let files = store.list_remote_files(&uid).unwrap();
        assert_eq!(files.len(), 2);
        let prefix = format!("{ROOT}/{app_id}/1/0-0/{}", store.worker_id);
        assert_eq!(files[0].path, format!("{prefix}_0.rfl"));
        assert_eq!(files[1].path, format!("{prefix}_1.rfl"));
        let remaining = store.list_remote_files(&other).unwrap();
        assert_eq!(remaining.len(), 1);
        assert_eq!(
            remaining[0].path,
            format!("{ROOT}/{app_id}/2/0-0/{}_2.rfl", store.worker_id)
        );

        let reason = PurgeReason::SHUFFLE_LEVEL_EXPLICIT_UNREGISTER(app_id, uid.shuffle_id);
        store
            .purge(&PurgeDataContext::new(&reason, stats.clone()))
            .await?;
        assert!(store.list_remote_files(&uid).unwrap().is_empty());
        let root = format!("{ROOT}/");
        for file in files {
            let key = file.path.strip_prefix(&root).unwrap();
            assert!(!store.operator.exists(key).await?);
        }
        assert_eq!(store.list_remote_files(&other).unwrap(), remaining);
        let key = remaining[0].path.strip_prefix(&root).unwrap();
        assert!(store.operator.exists(key).await?);
        assert_eq!(stats.snapshot().object_bytes, 4);
        Ok(())
    }
}
