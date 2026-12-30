use crate::app_manager::partition_identifier::PartitionUId;
use crate::app_manager::request_context::StorageId;
use anyhow::{anyhow, ensure, Context, Result};
use parking_lot::{Mutex, RwLock};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

/// A data/index pair. Clones refer to the same committed lengths and state.
#[derive(Clone)]
pub struct PartitionFile {
    inner: Arc<FileInner>,
}

#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
pub struct FileStats {
    data_len: u64,
    index_len: u64,
}

impl FileStats {
    pub fn merge(&mut self, delta: &FileStats) {
        self.data_len += delta.data_len;
        self.index_len += delta.index_len;
    }

    pub fn get_data_len(&self) -> u64 {
        self.data_len
    }

    pub fn get_index_len(&self) -> u64 {
        self.index_len
    }
}

impl From<(u64, u64)> for FileStats {
    fn from(value: (u64, u64)) -> Self {
        Self {
            data_len: value.0,
            index_len: value.1,
        }
    }
}

struct FileInner {
    storage_id: StorageId,
    uid: PartitionUId,
    writable_func: Box<dyn Fn(u64) -> bool + Send + Sync>,
    // When both locks are needed, acquire state before file_stats.
    state: Mutex<FileState>,
    file_stats: Mutex<FileStats>,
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
                writable_func: Box::new(writable_func),
                state: Mutex::new(FileState::Active),
                file_stats: Mutex::new(FileStats::default()),
            }),
        }
    }

    pub fn storage_id(&self) -> StorageId {
        self.inner.storage_id
    }

    pub fn file_stats(&self) -> FileStats {
        self.inner.file_stats.lock().clone()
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

    /// Advance the committed lengths after the data and index writes succeed.
    pub fn commit_write(&self, delta: FileStats) -> Result<()> {
        let mut state = self.inner.state.lock();
        ensure!(
            *state == FileState::Active,
            "partition file is no longer active"
        );

        let mut stats = self.inner.file_stats.lock();
        stats.merge(&delta);
        if !(self.inner.writable_func)(stats.get_data_len()) {
            *state = FileState::Pending;
        }
        Ok(())
    }

    pub fn is_active(&self) -> bool {
        let state = self.inner.state.lock();
        *state == FileState::Active
    }

    pub fn is_readable(&self) -> bool {
        let state = self.inner.state.lock();
        matches!(*state, FileState::Active | FileState::Pending)
            && self.file_stats().get_data_len() > 0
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
        PartitionFile::new(uid.clone(), storage_id, move |data_len| {
            threshold.is_none_or(|limit| data_len < limit)
        })
    }

    /// The caller holds the partition's async write lock from selection through
    /// both disk appends and `commit_write`. The list lock only protects rotation.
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
        self.files
            .read()
            .iter()
            .map(|file| file.file_stats().get_data_len())
            .sum()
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
        first.commit_write((4, index_size).into())?;
        let current = files.get_writable_file()?;
        assert_eq!(current.storage_id(), 0);
        let stats = current.file_stats();
        assert_eq!(stats.get_data_len(), 4);
        assert_eq!(stats.get_index_len(), index_size);
        current.commit_write((6, index_size).into())?;
        assert!(!first.is_active());
        assert!(first.is_readable());
        assert!(first.commit_write((1, index_size).into()).is_err());
        assert_eq!(first.file_stats(), FileStats::from((10, 2 * index_size)));

        let next = files.get_writable_file()?;
        assert_eq!(next.storage_id(), 1);
        assert_eq!(next.file_stats(), FileStats::default());
        assert_eq!(files.list_readable_files()?.len(), 1);
        assert_eq!(files.get_readable_file(0)?.file_stats().get_data_len(), 10);
        assert!(files.get_readable_file(1).is_err());
        next.commit_write((3, index_size).into())?;
        assert_eq!(next.file_stats(), FileStats::from((3, index_size)));
        assert!(next.is_active());
        assert_eq!(files.get_readable_file(1)?.file_stats().get_data_len(), 3);
        assert!(files.get_readable_file(2).is_err());
        assert_eq!(files.total_size(), 13);

        let readable: Vec<_> = files
            .list_readable_files()?
            .iter()
            .map(|file| (file.storage_id(), file.file_stats().get_data_len()))
            .collect();
        assert_eq!(readable, [(0, 10), (1, 3)]);
        Ok(())
    }
}
