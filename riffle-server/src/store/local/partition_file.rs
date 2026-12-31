use crate::app_manager::partition_identifier::PartitionUId;
use crate::app_manager::request_context::StorageId;
use crate::store::local::local_disk::LocalDisk;
use anyhow::{anyhow, ensure, Context, Result};
use libc::stat;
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
    io: LocalDisk,

    storage_id: StorageId,
    uid: PartitionUId,
    writable_func: Box<dyn Fn(u64) -> bool + Send + Sync>,
    // When both locks are needed, acquire state before file_stats.
    state: Mutex<FileState>,
    file_stats: Mutex<FileStats>,
}

impl PartitionFile {
    pub fn new(
        io: LocalDisk,
        uid: PartitionUId,
        storage_id: StorageId,
        writable_func: impl Fn(u64) -> bool + Send + Sync + 'static,
    ) -> Self {
        Self {
            inner: Arc::new(FileInner {
                io,
                uid,
                storage_id,
                writable_func: Box::new(writable_func),
                state: Mutex::new(FileState::Active),
                file_stats: Mutex::new(FileStats::default()),
            }),
        }
    }

    pub fn io(&self) -> &LocalDisk {
        &self.inner.io
    }

    pub fn uid(&self) -> &PartitionUId {
        &self.inner.uid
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
            *state = FileState::ReadOnly;
        }
        Ok(())
    }

    pub fn is_spillable(&self) -> bool {
        let state = self.inner.state.lock();
        state.is_active() && self.file_stats().get_data_len() > 0
    }

    pub fn mark_readonly(&self) -> bool {
        let mut state = self.inner.state.lock();
        if *state != FileState::Active {
            return false;
        }
        *state = FileState::ReadOnly;
        true
    }

    /// Claim a read-only file once for the entire upload, including retries.
    pub fn mark_upload(&self) -> bool {
        let mut state = self.inner.state.lock();
        if *state != FileState::ReadOnly {
            return false;
        }
        *state = FileState::Uploading;
        true
    }

    pub fn complete_upload(&self, success: bool) -> bool {
        let mut state = self.inner.state.lock();

        if *state != FileState::Uploading {
            return false;
        }

        *state = if success {
            FileState::Uploaded
        } else {
            FileState::UploadFailed
        };

        true
    }

    pub fn is_active(&self) -> bool {
        let state = self.inner.state.lock();
        state.is_active()
    }

    pub fn is_read_only(&self) -> bool {
        let state = self.inner.state.lock();
        state.is_readonly()
    }

    pub fn is_readable(&self) -> bool {
        let state = self.inner.state.lock();
        state.is_readable() && self.file_stats().get_data_len() > 0
    }

    pub fn is_uploaded(&self) -> bool {
        let state = self.inner.state.lock();
        state.is_uploaded()
    }
}

#[derive(Debug)]
pub struct FilePath {
    pub data_path: String,
    pub index_path: String,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq)]
pub enum FileState {
    Active,
    ReadOnly,
    Uploading,
    Uploaded,
    UploadFailed,
}

impl FileState {
    pub fn is_active(&self) -> bool {
        matches!(*self, Self::Active)
    }

    pub fn is_readable(&self) -> bool {
        matches!(
            *self,
            Self::Active | Self::ReadOnly | Self::Uploading | Self::UploadFailed
        )
    }

    pub fn is_uploaded(&self) -> bool {
        matches!(*self, Self::Uploaded)
    }

    pub fn is_readonly(&self) -> bool {
        matches!(*self, Self::ReadOnly)
    }
}

pub struct PartitionFiles {
    io: LocalDisk,
    partition_uid: PartitionUId,
    files: RwLock<Vec<PartitionFile>>,
    single_file_size_threshold: Option<u64>,
}

impl PartitionFiles {
    pub fn new(io: LocalDisk, uid: &PartitionUId, single_file_size_threshold: Option<u64>) -> Self {
        let first = Self::new_file(&io, uid, 0, single_file_size_threshold);
        Self {
            io,
            partition_uid: uid.clone(),
            files: RwLock::new(vec![first]),
            single_file_size_threshold,
        }
    }

    fn new_file(
        io: &LocalDisk,
        uid: &PartitionUId,
        storage_id: StorageId,
        threshold: Option<u64>,
    ) -> PartitionFile {
        PartitionFile::new(io.clone(), uid.clone(), storage_id, move |data_len| {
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
            &self.io,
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

    pub fn get_readable_files(&self) -> Result<Vec<PartitionFile>> {
        let files = self.files.read();
        Ok(files
            .iter()
            .filter(|file| file.is_readable())
            .cloned()
            .collect())
    }

    pub fn get_spillable_file(&self) -> Option<PartitionFile> {
        self.files
            .read()
            .last()
            .filter(|file| file.is_spillable())
            .cloned()
    }

    pub fn total_size(&self) -> u64 {
        self.files
            .read()
            .iter()
            .filter(|file| !file.is_uploaded())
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
        let dir = tempfile::tempdir()?;
        let path = dir.path().display().to_string();
        let runtime = crate::runtime::manager::RuntimeManager::default();
        let config = crate::config::LocalfileStoreConfig::new(vec![path.clone()]);
        let disk = LocalDisk::new(&runtime, &path, &config);
        let files = PartitionFiles::new(disk, &uid, Some(10));
        let first = files.get_writable_file()?;
        let paths = first.to_paths()?;
        assert_eq!(paths.data_path, "app/3/partition-7/0.data");
        assert_eq!(paths.index_path, "app/3/partition-7/0.index");
        assert!(files.get_readable_files()?.is_empty());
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
        assert_eq!(files.get_readable_files()?.len(), 1);
        assert_eq!(files.get_readable_file(0)?.file_stats().get_data_len(), 10);
        assert!(files.get_readable_file(1).is_err());
        next.commit_write((3, index_size).into())?;
        assert_eq!(next.file_stats(), FileStats::from((3, index_size)));
        assert!(next.is_active());
        assert_eq!(files.get_readable_file(1)?.file_stats().get_data_len(), 3);
        assert!(files.get_readable_file(2).is_err());
        assert_eq!(files.total_size(), 13);

        let readable: Vec<_> = files
            .get_readable_files()?
            .iter()
            .map(|file| (file.storage_id(), file.file_stats().get_data_len()))
            .collect();
        assert_eq!(readable, [(0, 10), (1, 3)]);
        Ok(())
    }
}
