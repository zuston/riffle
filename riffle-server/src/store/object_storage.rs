//! One memory spill produces one immutable object: [block data][block index].
//! Only published objects are visible to readers. No bucket listing is needed.

use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, Context, Result};
use async_trait::async_trait;
use futures::{stream, StreamExt};
use log::error;
use opendal::layers::TimeoutLayer;
use opendal::{services, Buffer, Operator};
use uuid::Uuid;

use super::{Persistent, RequireBufferResponse, ResponseData, ResponseDataIndex, Store};
use crate::app_manager::application_identifier::ApplicationId;
use crate::app_manager::partition_identifier::PartitionUId;
use crate::app_manager::request_context::{
    AcquireTicketContext, PurgeDataContext, ReadingIndexViewContext, ReadingViewContext,
    RegisterAppContext, ReleaseTicketContext, WritingViewContext,
};
use crate::config::{GcsStoreConfig, StorageType};
use crate::ddashmap::DDashMap;
use crate::error::WorkerError;
use crate::grpc::protobuf::uniffle::RemoteFile;
use crate::store::spill::hierarchy_event_bus::MAX_CONCURRENCY;

type ShuffleId = i32;
type PartitionId = i32;

pub struct ObjectStorage {
    operator: Operator,
    max_concurrency: usize,
    catalogs: DDashMap<ApplicationId, RemoteFileCatalog>,
}

impl ObjectStorage {
    pub fn from(conf: GcsStoreConfig) -> Self {
        let location = conf
            .root
            .trim_end_matches('/')
            .strip_prefix("gs://")
            .expect("gcs_store.root must be gs://bucket[/prefix]");
        let (bucket, prefix) = location.split_once('/').unwrap_or((location, ""));
        let mut builder = services::Gcs::default().bucket(bucket).root(prefix);
        if let Ok(host) = std::env::var("STORAGE_EMULATOR_HOST") {
            builder = builder
                .endpoint(host.trim_end_matches('/'))
                .disable_config_load()
                .disable_vm_metadata()
                .allow_anonymous();
        }
        let operator = Operator::new(builder)
            .expect("Failed to initialize GCS storage")
            .layer(TimeoutLayer::new().with_io_timeout(Duration::from_secs(conf.io_timeout_sec)))
            .finish();
        Self {
            operator,
            max_concurrency: conf.max_concurrency.clamp(1, MAX_CONCURRENCY),
            catalogs: Default::default(),
        }
    }

    pub(super) fn list_remote_files(&self, uid: &PartitionUId) -> Option<Vec<RemoteFile>> {
        let catalog = self.catalogs.get(&uid.app_id)?;
        Some(catalog.list_files(uid))
    }

    async fn delete(&self, path: &str) -> Result<()> {
        self.operator
            .delete(path)
            .await
            .with_context(|| format!("Failed to delete shuffle object {path}"))
    }
}

impl Persistent for ObjectStorage {}

#[async_trait]
impl Store for ObjectStorage {
    fn initialize(self: Arc<Self>) -> Result<(), WorkerError> {
        Ok(())
    }

    fn register_app(&self, ctx: RegisterAppContext) -> Result<()> {
        let app_id = ApplicationId::from(ctx.app_id.as_str());
        self.catalogs.entry(app_id).or_default();
        Ok(())
    }

    async fn storage_type(&self) -> StorageType {
        StorageType::GCS
    }

    async fn check_health(&self) -> Result<bool> {
        Ok(true)
    }

    async fn insert(&self, ctx: WritingViewContext) -> Result<(), WorkerError> {
        let blocks = ctx.data_blocks.as_persistent_blocks();
        if blocks.is_empty() {
            return Ok(());
        }

        let uid = &ctx.uid;
        let format = self.as_format(blocks, 0)?;
        let file = RemoteFile {
            path: format!(
                "{}/{}/{}/{}.rfl",
                uid.app_id,
                uid.shuffle_id,
                uid.partition_id,
                Uuid::new_v4()
            ),
            data_length: format.len as i64,
            index_length: format.index.len() as i64,
        };
        // OpenDAL accepts a chain of Bytes, so the spill needs no contiguous
        // copy of the partition and no intermediate file.
        let mut chunks = format.data.always_bytes();
        chunks.push(format.index.freeze());
        self.operator
            .write(&file.path, Buffer::from(chunks))
            .await
            .with_context(|| format!("Failed to upload {}", file.path))?;

        let Some(catalog) = self.catalogs.get(&uid.app_id) else {
            if let Err(err) = self.delete(&file.path).await {
                error!("{err:#}");
            }
            return Err(WorkerError::APP_HAS_BEEN_PURGED);
        };
        ctx.app_stats.inc_object_storage(file.data_length as u64);
        catalog.publish(uid, file);
        Ok(())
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
                ctx.app_stats.dec_object_storage(file.data_length as u64);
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

    async fn get_index(
        &self,
        _: ReadingIndexViewContext,
    ) -> Result<ResponseDataIndex, WorkerError> {
        Err(anyhow!("Object indexes are read directly from object storage").into())
    }

    async fn get_data(&self, _: ReadingViewContext) -> Result<ResponseData, WorkerError> {
        Err(anyhow!("Object data is read directly from object storage").into())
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
