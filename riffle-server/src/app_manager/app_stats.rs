use crate::grpc::protobuf::uniffle;
use crate::metric::RESIDENT_BYTES;
use serde::Serialize;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::Arc;

/// Tracks received bytes and resident data bytes in each storage tier.
#[derive(Clone, Debug, Default)]
pub struct AppStats {
    inner: Arc<Inner>,
}

#[derive(Debug, Default)]
pub struct Inner {
    received_bytes: AtomicU64,
    memory_bytes: AtomicU64,
    localfile_bytes: AtomicU64,
    hdfs_bytes: AtomicU64,
    object_storage_bytes: AtomicU64,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct AppStatsSnapshot {
    pub received_bytes: u64,
    pub resident_bytes: u64,
    pub memory_bytes: u64,
    pub localfile_bytes: u64,
    pub hdfs_bytes: u64,
    #[serde(skip_serializing_if = "is_zero")]
    pub object_bytes: u64,
}

fn is_zero(bytes: &u64) -> bool {
    *bytes == 0
}

impl AppStats {
    pub fn inc_received(&self, size: u64) {
        self.inner.received_bytes.fetch_add(size, Relaxed);
    }

    pub fn inc_memory(&self, size: u64) {
        self.inner.memory_bytes.fetch_add(size, Relaxed);
        RESIDENT_BYTES.add(size as i64);
    }

    pub fn dec_memory(&self, size: u64) {
        self.inner.memory_bytes.fetch_sub(size, Relaxed);
        RESIDENT_BYTES.sub(size as i64);
    }

    pub fn inc_localfile(&self, size: u64) {
        self.inner.localfile_bytes.fetch_add(size, Relaxed);
        RESIDENT_BYTES.add(size as i64);
    }

    pub fn dec_localfile(&self, size: u64) {
        self.inner.localfile_bytes.fetch_sub(size, Relaxed);
        RESIDENT_BYTES.sub(size as i64);
    }

    pub fn inc_hdfs(&self, size: u64) {
        self.inner.hdfs_bytes.fetch_add(size, Relaxed);
        RESIDENT_BYTES.add(size as i64);
    }

    pub fn dec_hdfs(&self, size: u64) {
        self.inner.hdfs_bytes.fetch_sub(size, Relaxed);
        RESIDENT_BYTES.sub(size as i64);
    }

    pub fn inc_object_storage(&self, size: u64) {
        self.inner.object_storage_bytes.fetch_add(size, Relaxed);
        RESIDENT_BYTES.add(size as i64);
    }

    pub fn dec_object_storage(&self, size: u64) {
        self.inner.object_storage_bytes.fetch_sub(size, Relaxed);
        RESIDENT_BYTES.sub(size as i64);
    }

    pub fn snapshot(&self) -> AppStatsSnapshot {
        let memory_bytes = self.inner.memory_bytes.load(Relaxed);
        let localfile_bytes = self.inner.localfile_bytes.load(Relaxed);
        let hdfs_bytes = self.inner.hdfs_bytes.load(Relaxed);
        let object_storage_bytes = self.inner.object_storage_bytes.load(Relaxed);
        AppStatsSnapshot {
            received_bytes: self.inner.received_bytes.load(Relaxed),
            resident_bytes: memory_bytes
                .saturating_add(localfile_bytes)
                .saturating_add(hdfs_bytes)
                .saturating_add(object_storage_bytes),
            memory_bytes,
            localfile_bytes,
            hdfs_bytes,
            object_bytes: object_storage_bytes,
        }
    }
}

impl From<uniffle::ApplicationInfo> for AppStats {
    fn from(app_info: uniffle::ApplicationInfo) -> Self {
        let inner = Arc::new(Inner {
            received_bytes: AtomicU64::new(app_info.total_size as u64),
            memory_bytes: AtomicU64::new(app_info.memory_size as u64),
            localfile_bytes: AtomicU64::new(app_info.local_total_size as u64),
            hdfs_bytes: AtomicU64::new(app_info.hadoop_total_size as u64),
            // Object storage usage is tracked only on the worker.
            object_storage_bytes: AtomicU64::default(),
        });
        Self { inner }
    }
}
