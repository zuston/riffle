use super::partition_file::PartitionFile;
use super::read_options::{ReadOptions, ReadRange};
use super::LocalIO;
use crate::app_manager::app_stats::AppStats;
use crate::app_manager::application_identifier::ApplicationId;
use crate::app_manager::request_context::{WritingData, WritingViewContext};
use crate::config::FileSpillOptions;
use crate::error::WorkerError;
use crate::runtime::manager::RuntimeManager;
use crate::store::hybrid::PersistentStore;
use crate::store::index_codec::{IndexCodec, INDEX_BLOCK_SIZE};
use crate::store::Block;
use anyhow::{ensure, Result};
use async_channel::{Sender, TrySendError};
use async_trait::async_trait;
use bytes::Bytes;
use log::{error, warn};
use std::sync::Arc;
use std::time::Duration;

#[async_trait]
pub trait FileSpillHandler: Send + Sync {
    /// Perform one upload attempt. The spiller manages retries.
    async fn upload(&self, file: &PartitionFile) -> Result<()>;

    /// Call `PartitionFile::complete_upload` before applying side effects.
    /// Errors here never retry the upload.
    async fn on_complete(&self, file: &PartitionFile, result: Result<()>) -> Result<()>;
}

pub type FileSpillManagerRef = Arc<FileSpillManager>;

/// Keep the same byte reservation from enqueue through retries and local cleanup.
struct FileSpillTask {
    file: PartitionFile,
    bytes: u64,
}

impl From<PartitionFile> for FileSpillTask {
    fn from(f: PartitionFile) -> Self {
        let bytes = f.file_stats().get_data_len();
        f.io().inc_in_flight_spill_bytes(bytes);
        Self { file: f, bytes }
    }
}

impl Drop for FileSpillTask {
    fn drop(&mut self) {
        self.file.io().dec_in_flight_spill_bytes(self.bytes);
    }
}

pub struct FileSpillManager {
    sender: Sender<FileSpillTask>,
}

impl FileSpillManager {
    pub fn new(
        runtime_manager: &RuntimeManager,
        options: FileSpillOptions,
        handler: Arc<dyn FileSpillHandler>,
    ) -> Result<Arc<Self>> {
        ensure!(
            options.max_concurrency > 0,
            "max_concurrency must be positive"
        );
        ensure!(options.max_attempts > 0, "max_attempts must be positive");

        let (sender, receiver) = async_channel::unbounded::<FileSpillTask>();
        // Each worker runs one upload at a time. Only the spiller owns the sender,
        // so dropping the last handle lets workers drain the queue and exit.
        for id in 0..options.max_concurrency {
            let receiver = receiver.clone();
            let handler = Arc::clone(&handler);
            runtime_manager
                .remote_store_write_runtime
                .spawn_with_await_tree(&format!("partition-file-spiller-{id}"), async move {
                    while let Ok(spill) = receiver.recv().await {
                        let file = &spill.file;
                        if !file.mark_upload() {
                            continue;
                        }
                        let result =
                            Self::upload_with_retry(file, &options, handler.as_ref()).await;
                        if let Err(err) = handler.on_complete(file, result).await {
                            error!("Failed to complete spill of {:?}: {err:#}", file.to_paths());
                        }
                    }
                });
        }
        Ok(Arc::new(Self { sender }))
    }

    /// Never block a local writer. A full or closed queue returns the file to the caller.
    pub fn add(&self, file: PartitionFile) -> Result<(), TrySendError<PartitionFile>> {
        self.sender.try_send(file.into()).map_err(|err| match err {
            TrySendError::Full(spill) => TrySendError::Full(spill.file.clone()),
            TrySendError::Closed(spill) => TrySendError::Closed(spill.file.clone()),
        })
    }

    async fn upload_with_retry(
        file: &PartitionFile,
        options: &FileSpillOptions,
        handler: &dyn FileSpillHandler,
    ) -> Result<()> {
        let mut attempt = 1;
        loop {
            let Err(err) = handler.upload(file).await else {
                return Ok(());
            };
            if attempt == options.max_attempts {
                error!(
                    "Giving up upload of {:?} after {attempt} attempts: {err:#}",
                    file.to_paths()
                );
                return Err(err);
            }
            warn!(
                "Upload of {:?} failed on attempt {attempt}: {err:#}",
                file.to_paths()
            );
            tokio::time::sleep(Duration::from_millis(options.retry_interval_ms)).await;
            attempt += 1;
        }
    }
}

type GetAppStatsFunc = Box<dyn Fn(&ApplicationId) -> Option<AppStats> + Send + Sync>;

pub(crate) struct LocalSpillHandler {
    remote_store: Arc<dyn PersistentStore>,
    get_app_stats_func: GetAppStatsFunc,
}

impl LocalSpillHandler {
    pub fn new(remote_store: Arc<dyn PersistentStore>, get_app_stats: GetAppStatsFunc) -> Self {
        Self {
            remote_store,
            get_app_stats_func: get_app_stats,
        }
    }

    async fn read_committed(file: &PartitionFile, path: &str, len: u64) -> Result<Bytes> {
        // The physical file may include direct I/O padding beyond the committed length.
        let options = ReadOptions::default().with_read_range(ReadRange::RANGE(0, len));
        let bytes = file.io().read(path, options).await?.freeze();
        ensure!(
            bytes.len() as u64 == len,
            "Short read of {path}: expected {len}, got {}",
            bytes.len()
        );
        Ok(bytes)
    }

    fn build_blocks(mut index: Bytes, mut data: Bytes) -> Result<Vec<Block>> {
        ensure!(
            index.len().is_multiple_of(INDEX_BLOCK_SIZE),
            "Incomplete index entry at the end of {} bytes",
            index.len()
        );
        let mut blocks = Vec::with_capacity(index.len() / INDEX_BLOCK_SIZE);
        let data_len = data.len();
        while !index.is_empty() {
            let entry = IndexCodec::decode(index.split_to(INDEX_BLOCK_SIZE))?;
            let offset = data_len - data.len();
            ensure!(
                usize::try_from(entry.offset)? == offset
                    && entry.length > 0
                    && entry.length as usize <= data.len(),
                "Invalid block {} at offset {offset}",
                entry.block_id
            );
            blocks.push(Block {
                block_id: entry.block_id,
                length: entry.length,
                uncompress_length: entry.uncompress_length,
                crc: entry.crc,
                task_attempt_id: entry.task_attempt_id,
                data: data.split_to(entry.length as usize),
            });
        }
        ensure!(
            data.is_empty(),
            "Index leaves {} data bytes unaccounted for",
            data.len()
        );
        Ok(blocks)
    }
}

#[async_trait]
impl FileSpillHandler for LocalSpillHandler {
    async fn upload(&self, file: &PartitionFile) -> Result<()> {
        ensure!(!file.is_active(), "Cannot spill an active partition file");

        let uid = file.uid();
        let app_stats =
            (self.get_app_stats_func)(&uid.app_id).ok_or(WorkerError::APP_HAS_BEEN_PURGED)?;

        let paths = file.to_paths()?;
        let stats = file.file_stats();

        let index = Self::read_committed(file, &paths.index_path, stats.get_index_len()).await?;
        let data = Self::read_committed(file, &paths.data_path, stats.get_data_len()).await?;

        let blocks = Self::build_blocks(index, data)?;
        if blocks.is_empty() {
            return Ok(());
        }

        let ctx = WritingViewContext {
            uid: uid.clone(),
            data_blocks: WritingData::Owned(blocks),
            data_size: stats.get_data_len(),
            app_stats,
        };
        self.remote_store.insert(ctx).await?;
        Ok(())
    }

    async fn on_complete(&self, file: &PartitionFile, result: Result<()>) -> Result<()> {
        use crate::metric::{GAUGE_LOCAL_DISK_SERVICE_USED, TOTAL_LOCALFILE_SPILLS};

        if !file.complete_upload(result.is_ok()) {
            return Ok(());
        }

        if result.is_err() {
            TOTAL_LOCALFILE_SPILLS.with_label_values(&["failed"]).inc();
            return Ok(());
        }

        TOTAL_LOCALFILE_SPILLS.with_label_values(&["success"]).inc();

        let paths = file.to_paths()?;
        let io = file.io();
        io.delete(&paths.index_path).await?;
        io.delete(&paths.data_path).await?;

        let size = file.file_stats().get_data_len();
        if let Some(stats) = (self.get_app_stats_func)(&file.uid().app_id) {
            stats.dec_localfile(size);
        }
        GAUGE_LOCAL_DISK_SERVICE_USED
            .with_label_values(&[&io.root()])
            .sub(size as i64);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::app_manager::partition_identifier::PartitionUId;
    use crate::config::LocalfileStoreConfig;
    use crate::store::local::local_disk::LocalDisk;
    use crate::store::local::partition_file::PartitionFiles;
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
    use std::sync::mpsc::{self, RecvTimeoutError};
    use tokio::sync::Semaphore;

    struct MockSpillHandler {
        attempts: [AtomicUsize; 3],
        in_flight: AtomicUsize,
        started: mpsc::Sender<usize>,
        resume: Arc<Semaphore>,
        completed: mpsc::Sender<(usize, usize, bool)>,
    }

    #[async_trait]
    impl FileSpillHandler for MockSpillHandler {
        async fn upload(&self, file: &PartitionFile) -> Result<()> {
            let id = file.storage_id() as usize;
            let attempt = self.attempts[id].fetch_add(1, SeqCst) + 1;
            self.started.send(self.in_flight.fetch_add(1, SeqCst) + 1)?;
            let _permit = self.resume.acquire().await?;
            self.in_flight.fetch_sub(1, SeqCst);

            match id {
                0 => Ok(()),
                1 if attempt == 3 => Ok(()),
                _ => anyhow::bail!("Simulated upload failure"),
            }
        }

        async fn on_complete(&self, file: &PartitionFile, result: Result<()>) -> Result<()> {
            let id = file.storage_id() as usize;
            file.complete_upload(result.is_ok());
            self.completed
                .send((id, self.attempts[id].load(SeqCst), result.is_ok()))?;
            Ok(())
        }
    }

    #[test]
    fn upload_retry_and_concurrency_test() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().display().to_string();
        let runtime = RuntimeManager::default();
        let config = LocalfileStoreConfig::new(vec![path.clone()]);
        let disk = LocalDisk::new(&runtime, &path, &config);
        let uid = PartitionUId::new(&ApplicationId::from("spill"), 1, 0);
        let files = PartitionFiles::new(disk, &uid, Some(1));
        let options = FileSpillOptions {
            max_concurrency: 2,
            max_attempts: 3,
            retry_interval_ms: 0,
            ..Default::default()
        };
        let (started, uploads) = mpsc::channel();
        let (completed, results) = mpsc::channel();
        let resume = Arc::new(Semaphore::new(0));
        let handler = Arc::new(MockSpillHandler {
            attempts: Default::default(),
            in_flight: Default::default(),
            started,
            resume: resume.clone(),
            completed,
        });
        let manager = FileSpillManager::new(&runtime, options, handler)?;
        for _ in 0..3 {
            let file = files.get_writable_file()?;
            file.commit_write((1, INDEX_BLOCK_SIZE as u64).into())?;
            assert!(manager.add(file).is_ok());
        }

        // Hold both workers inside upload before letting either attempt finish.
        let timeout = Duration::from_secs(5);
        let first = uploads.recv_timeout(timeout)?;
        let second = uploads.recv_timeout(timeout)?;
        assert_eq!(first.max(second), options.max_concurrency);
        assert_eq!(manager.sender.len(), 1);
        drop(manager);
        resume.add_permits(options.max_concurrency);

        // Wait for all workers to exit so duplicate callbacks are observable.
        let mut callbacks = Vec::new();
        loop {
            match results.recv_timeout(timeout) {
                Ok(result) => callbacks.push(result),
                Err(RecvTimeoutError::Disconnected) => break,
                Err(err) => return Err(err.into()),
            }
        }
        assert!(uploads.try_iter().all(|n| n <= options.max_concurrency));
        callbacks.sort_unstable();
        assert_eq!(callbacks, [(0, 1, true), (1, 3, true), (2, 3, false)]);
        assert_eq!(files.total_size(), 1);
        assert!(files.get_readable_file(2).is_ok());
        Ok(())
    }
}
