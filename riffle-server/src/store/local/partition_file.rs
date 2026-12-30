use crate::app_manager::partition_identifier::PartitionUId;
use crate::app_manager::request_context::StorageId;
use anyhow::{anyhow, ensure, Context, Result};
use parking_lot::{Mutex, RwLock};
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

/// A data/index pair. Clones refer to the same committed lengths and state.
#[derive(Clone)]
pub struct PartitionFile {
    inner: Arc<FileInner>,
}

struct FileInner {
    storage_id: StorageId,
    uid: PartitionUId,
    state: Mutex<FileState>,
    writable_func: Box<dyn Fn(u64) -> bool + Send + Sync>,
    offset: AtomicU64,
    index_len: AtomicU64,
}

impl PartitionFile {
    pub fn new(
        uid: PartitionUId,
        storage_id: StorageId,
        writable_func: impl Fn(u64) -> bool + Send + Sync + 'static,
    ) -> Self {
        Self {
            inner: Arc::new(FileInner {
                uid,
                storage_id,
                state: Mutex::new(FileState::Active),
                offset: AtomicU64::new(0),
                index_len: AtomicU64::new(0),
                writable_func: Box::new(writable_func),
            }),
        }
    }

    pub fn storage_id(&self) -> StorageId {
        self.inner.storage_id
    }

    pub fn offset(&self) -> u64 {
        self.inner.offset.load(Ordering::Acquire)
    }

    /// Capture both lengths from the same append before doing any disk I/O.
    pub fn committed_lengths(&self) -> (u64, u64) {
        let _state = self.inner.state.lock();
        (self.offset(), self.inner.index_len.load(Ordering::Relaxed))
    }

    pub fn to_paths(&self) -> Result<FilePath> {
        let uid = &self.inner.uid;
        let prefix = format!(
            "{}/{}/partition-{}/{}",
            uid.app_id,
            uid.shuffle_id,
            uid.partition_id,
            self.storage_id(),
        );
        Ok(FilePath {
            data_path: format!("{prefix}.data"),
            index_path: format!("{prefix}.index"),
        })
    }

    /// Advance both offsets after the data and index writes succeed.
    pub fn incr_offset(&self, delta: u64, index_delta: u64) -> Result<()> {
        let mut state = self.inner.state.lock();
        ensure!(
            *state == FileState::Active,
            "partition file is no longer active"
        );

        let next_offset = self
            .offset()
            .checked_add(delta)
            .context("partition file offset overflow")?;
        let index_len = self
            .inner
            .index_len
            .load(Ordering::Relaxed)
            .checked_add(index_delta)
            .context("partition index length overflow")?;
        if !(self.inner.writable_func)(next_offset) {
            *state = FileState::Pending;
        }
        self.inner.index_len.store(index_len, Ordering::Relaxed);
        self.inner.offset.store(next_offset, Ordering::Release);
        Ok(())
    }

    pub fn is_active(&self) -> bool {
        let state = self.inner.state.lock();
        *state == FileState::Active
    }

    pub fn is_readable(&self) -> bool {
        let state = self.inner.state.lock();
        self.offset() > 0 && matches!(*state, FileState::Active | FileState::Pending)
    }
}

#[derive(Debug)]
pub struct FilePath {
    pub data_path: String,
    pub index_path: String,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum FileState {
    Active,
    Pending,
    Uploading,
    Uploaded,
}

pub struct PartitionFiles {
    partition_uid: PartitionUId,
    files: RwLock<Vec<PartitionFile>>,
    single_file_size_threshold: Option<u64>,
}

impl PartitionFiles {
    pub fn new(uid: &PartitionUId, single_file_size_threshold: Option<u64>) -> Self {
        let first = Self::new_file(uid, 0, single_file_size_threshold);
        Self {
            partition_uid: uid.clone(),
            files: RwLock::new(vec![first]),
            single_file_size_threshold,
        }
    }

    fn new_file(
        uid: &PartitionUId,
        storage_id: StorageId,
        threshold: Option<u64>,
    ) -> PartitionFile {
        PartitionFile::new(uid.clone(), storage_id, move |offset| {
            threshold.is_none_or(|limit| offset < limit)
        })
    }

    /// The caller holds the partition's async write lock from selection through
    /// both disk appends and incr_offset. The list lock only protects rotation.
    pub fn get_writable_file(&self) -> Result<PartitionFile> {
        let mut files = self.files.write();
        let last = files.last().context("partition has no files")?;
        if last.is_active() {
            return Ok(last.clone());
        }

        let storage_id = last
            .storage_id()
            .checked_add(1)
            .context("partition exhausted storage IDs")?;
        let next = Self::new_file(
            &self.partition_uid,
            storage_id,
            self.single_file_size_threshold,
        );
        files.push(next.clone());
        Ok(next)
    }

    pub fn get_readable_file(&self, storage_id: StorageId) -> Result<PartitionFile> {
        let index = usize::try_from(storage_id)
            .with_context(|| format!("Invalid storage ID {storage_id}"))?;
        let files = self.files.read();
        let file = files
            .get(index)
            .with_context(|| format!("Storage ID {storage_id} not found"))?;
        if !file.is_readable() {
            return Err(anyhow!("File {storage_id} not readable"));
        }
        Ok(file.clone())
    }

    pub fn list_readable_files(&self) -> Result<Vec<PartitionFile>> {
        let files = self.files.read();
        Ok(files
            .iter()
            .filter(|file| file.is_readable())
            .cloned()
            .collect())
    }

    pub fn total_size(&self) -> u64 {
        self.files.read().iter().map(PartitionFile::offset).sum()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::app_manager::application_identifier::ApplicationId;
    use crate::store::index_codec::INDEX_BLOCK_SIZE;

    #[test]
    fn basic_test() -> Result<()> {
        let uid = PartitionUId::new(&ApplicationId::from("app"), 3, 7);
        let files = PartitionFiles::new(&uid, Some(10));
        let first = files.get_writable_file()?;
        let paths = first.to_paths()?;
        assert_eq!(paths.data_path, "app/3/partition-7/0.data");
        assert_eq!(paths.index_path, "app/3/partition-7/0.index");
        assert!(files.list_readable_files()?.is_empty());
        assert_eq!(files.total_size(), 0);

        let index_size = INDEX_BLOCK_SIZE as u64;
        first.incr_offset(4, index_size)?;
        let current = files.get_writable_file()?;
        assert_eq!(current.storage_id(), 0);
        assert_eq!(current.offset(), 4);
        current.incr_offset(6, index_size)?;
        assert!(!first.is_active());
        assert!(first.is_readable());
        assert!(first.incr_offset(1, index_size).is_err());
        assert_eq!(first.committed_lengths(), (10, 2 * index_size));

        let next = files.get_writable_file()?;
        assert_eq!(next.storage_id(), 1);
        assert_eq!(next.offset(), 0);
        assert_eq!(files.list_readable_files()?.len(), 1);
        assert_eq!(files.get_readable_file(0)?.offset(), 10);
        assert!(files.get_readable_file(1).is_err());
        next.incr_offset(3, index_size)?;
        assert_eq!(next.committed_lengths(), (3, index_size));
        assert!(next.is_active());
        assert_eq!(files.get_readable_file(1)?.offset(), 3);
        assert!(files.get_readable_file(2).is_err());
        assert_eq!(files.total_size(), 13);

        let readable: Vec<_> = files
            .list_readable_files()?
            .iter()
            .map(|file| (file.storage_id(), file.offset()))
            .collect();
        assert_eq!(readable, [(0, 10), (1, 3)]);
        Ok(())
    }
}
