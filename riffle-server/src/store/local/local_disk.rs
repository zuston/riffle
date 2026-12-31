use crate::app_manager::SHUFFLE_SERVER_ID;
use crate::await_tree::AWAIT_TREE_REGISTRY;
use crate::config::LocalfileStoreConfig;
use crate::error::WorkerError;
use crate::metric::{
    GAUGE_LOCAL_DISK_CAPACITY, GAUGE_LOCAL_DISK_IS_CORRUPTED, GAUGE_LOCAL_DISK_IS_HEALTHY,
    GAUGE_LOCAL_DISK_USED, GAUGE_LOCAL_DISK_USED_RATIO, LOCALFILE_DISK_APPEND_OPERATION_DURATION,
    LOCALFILE_DISK_DELETE_OPERATION_DURATION, LOCALFILE_DISK_DIRECT_APPEND_OPERATION_DURATION,
    LOCALFILE_DISK_DIRECT_READ_OPERATION_DURATION, LOCALFILE_DISK_READ_OPERATION_DURATION,
    TOTAL_LOCAL_DISK_APPEND_OPERATION_BYTES_COUNTER, TOTAL_LOCAL_DISK_APPEND_OPERATION_COUNTER,
    TOTAL_LOCAL_DISK_READ_OPERATION_BYTES_COUNTER, TOTAL_LOCAL_DISK_READ_OPERATION_COUNTER,
};
use crate::runtime::manager::RuntimeManager;
use crate::store::local::io_layer_await_tree::AwaitTreeLayer;
use crate::store::local::io_layer_metrics::MetricsLayer;
use crate::store::local::io_layer_read_ahead::ReadAheadLayer;
use crate::store::local::io_layer_retry::{IoLayerRetry, RETRY_MAX_TIMES};
use crate::store::local::io_layer_throttle::{ThrottleLayer, ThroughputBasedRateLimiter};
use crate::store::local::io_layer_timeout::TimeoutLayer;
use crate::store::local::layers::{Handler, OperatorBuilder};
use crate::store::local::options::WriteOptions;
use crate::store::local::read_options::{ReadOptions, ReadRange};
use crate::store::local::sync_io::SyncLocalIO;
#[cfg(all(feature = "io-uring", target_os = "linux"))]
use crate::store::local::uring_io::UringIoEngineBuilder;
use crate::store::local::{DiskStat, FileStat, LocalDiskStorage, LocalIO};
use crate::store::DataBytes;
use crate::util;
use anyhow::{Context, Result};
use async_trait::async_trait;
use await_tree::InstrumentAwait;
use bytes::Bytes;
use bytesize::ByteSize;
use clap::error::ErrorKind::Io;
use log::{error, warn};
use once_cell::sync::OnceCell;
use std::ops::Deref;
use std::str::FromStr;
use std::sync::atomic::Ordering::SeqCst;
use std::sync::atomic::{AtomicBool, AtomicU64};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::time::{timeout, Instant};
use tracing::{info, Instrument};

#[derive(Clone)]
pub struct LocalDisk {
    inner: Arc<Inner>,
}

impl Deref for LocalDisk {
    type Target = Handler;

    fn deref(&self) -> &Self::Target {
        &self.inner.io_handler
    }
}

unsafe impl Send for LocalDisk {}
unsafe impl Sync for LocalDisk {}

struct Inner {
    root: String,

    io_handler: Handler,
    write_limiter: Arc<Semaphore>,

    is_corrupted: Arc<AtomicBool>,
    is_space_enough: Arc<AtomicBool>,
    is_operation_normal: Arc<AtomicBool>,

    high_watermark: f32,
    low_watermark: f32,

    // for localfile -> remote storage spill
    spill_watermarks: SpillWatermarks,
    in_flight_spill_bytes: AtomicU64,

    healthy_check_interval_sec: u64,

    // only for the test case
    capacity_ref: OnceCell<Arc<AtomicU64>>,
    available_ref: OnceCell<Arc<AtomicU64>>,
}

struct SpillWatermarks {
    high: f64,
    low: f64,
}

impl SpillWatermarks {
    fn from_config(config: &LocalfileStoreConfig) -> Self {
        let options = config.async_spill.unwrap_or_default();
        let high = options
            .disk_spill_high_watermark_ratio
            .unwrap_or(f64::from(config.disk_high_watermark));
        let low = options
            .disk_spill_low_watermark_ratio
            .unwrap_or(f64::from(config.disk_low_watermark));
        if options.spill_on_disk_pressure {
            assert!(
                0.0 < low && low < high && high <= 1.0,
                "disk spill watermarks must satisfy 0 < low < high <= 1, got low={low}, high={high}"
            );
        }
        Self { high, low }
    }
}

impl LocalDisk {
    pub fn new(
        runtime_manager: &RuntimeManager,
        root: &str,
        config: &LocalfileStoreConfig,
    ) -> LocalDisk {
        let high_watermark = config.disk_high_watermark;
        let low_watermark = config.disk_low_watermark;
        let spill_watermarks = SpillWatermarks::from_config(config);
        assert!(
            config.write_concurrency_per_disk > 0,
            "write_concurrency_per_disk must be greater than 0"
        );
        let write_capacity = ByteSize::from_str(&config.disk_write_buf_capacity).unwrap();
        let read_capacity = ByteSize::from_str(&config.disk_read_buf_capacity).unwrap();

        let underlying_io_handler = SyncLocalIO::new(
            &runtime_manager.read_runtime,
            &runtime_manager.localfile_write_runtime,
            root,
            Some(write_capacity.as_u64() as usize),
            Some(read_capacity.as_u64() as usize),
        );

        #[cfg(all(feature = "io-uring", target_os = "linux"))]
        info!("Binary compiled with the io-uring feature enabled.");

        #[cfg(all(feature = "io-uring", target_os = "linux"))]
        let mut operator_builder = if let Some(cfg) = &config.io_uring_options {
            info!("io-uring engine is activated!");
            OperatorBuilder::new(Arc::new(Box::new(
                UringIoEngineBuilder::new()
                    .with_threads(cfg.threads)
                    .with_io_depth(cfg.io_depth)
                    .build(underlying_io_handler)
                    .unwrap(),
            )))
        } else {
            OperatorBuilder::new(Arc::new(Box::new(underlying_io_handler)))
        };

        #[cfg(not(all(feature = "io-uring", target_os = "linux")))]
        let mut operator_builder = OperatorBuilder::new(Arc::new(Box::new(underlying_io_handler)));

        if let Some(conf) = config.io_limiter.as_ref() {
            operator_builder = operator_builder.layer(ThrottleLayer::new(
                &runtime_manager.localfile_write_runtime,
                &conf,
            ));
            info!(
                "IO layer of throttle is enabled for disk: {}. throughput: {}/s",
                root, conf.capacity
            );
        }
        if let Some(options) = config.read_ahead_options.as_ref() {
            operator_builder =
                operator_builder.layer(ReadAheadLayer::new(root, options, runtime_manager.clone()));
            info!("Read ahead layer is enabled for disk: {}.", root);
        }
        let io_handler = operator_builder
            .layer(TimeoutLayer::new(config.io_duration_threshold_sec))
            .layer(IoLayerRetry::new(RETRY_MAX_TIMES, root))
            .layer(AwaitTreeLayer::new(root))
            .layer(MetricsLayer::new(root))
            .build();

        let local_disk = Self {
            inner: Arc::new(Inner {
                root: root.to_owned(),
                io_handler,
                write_limiter: Arc::new(Semaphore::new(config.write_concurrency_per_disk)),
                is_corrupted: Arc::new(AtomicBool::new(false)),
                is_space_enough: Arc::new(AtomicBool::new(true)),
                is_operation_normal: Arc::new(AtomicBool::new(true)),
                high_watermark,
                low_watermark,
                spill_watermarks,
                in_flight_spill_bytes: AtomicU64::new(0),
                healthy_check_interval_sec: config.disk_healthy_check_interval_sec,
                capacity_ref: Default::default(),
                available_ref: Default::default(),
            }),
        };

        // in test env, this disk detection will always make disk unhealthy status
        #[cfg(not(test))]
        {
            info!("Starting the disk:{} checker", root);
            let runtime = runtime_manager.clone().default_runtime.clone();
            let local_disk_clone = local_disk.clone();
            let span = format!("disk[{}] checker", root);
            runtime.spawn_with_await_tree(&span, async move {
                info!(
                    "starting the disk[{}] checker",
                    &local_disk_clone.inner.root
                );
                if let Err(e) = local_disk_clone.schedule_check().await {
                    error!(
                        "disk[{}] checker exit. err: {:?}",
                        &local_disk_clone.inner.root, e
                    )
                }
            });
        }

        local_disk
    }

    pub fn with_capacity(&self, capacity_ref: Arc<AtomicU64>) {
        let _ = self.inner.capacity_ref.set(capacity_ref);
    }

    pub fn with_available(&self, available_ref: Arc<AtomicU64>) {
        let _ = self.inner.available_ref.set(available_ref);
    }

    pub fn root(&self) -> String {
        self.inner.root.to_owned()
    }

    pub(crate) async fn acquire_write_permit(&self) -> Result<OwnedSemaphorePermit, WorkerError> {
        Ok(self.inner.write_limiter.clone().acquire_owned().await?)
    }

    async fn schedule_check(&self) -> Result<()> {
        loop {
            if self.is_corrupted()? {
                info!(
                    "No longer detection for [{}] due to disk corruption",
                    &self.inner.root
                );
                return Ok(());
            }

            match self
                .capacity_check()
                .instrument_await("capacity check")
                .await
            {
                Err(e) => {
                    error!(
                        "Errors on checking disk capacity: {}. err: {:#?}",
                        &self.inner.root, e
                    );
                    self.mark_space_insufficient();
                }
                Ok(is_space_enough) => {
                    if is_space_enough {
                        self.mark_space_sufficient();
                    } else {
                        self.mark_space_insufficient();
                    }
                }
            }

            match self
                .write_read_check()
                .instrument_await("write+read checking")
                .await
            {
                Err(error) => match error {
                    WorkerError::FUTURE_EXEC_TIMEOUT(e) => {
                        error!("write+read check:{} timed out: {}", &self.inner.root, e);
                        self.mark_operation_abnormal();
                    }
                    error => {
                        // Check if this is an ENOSPC (no space left on device) error
                        let error_msg = error.to_string();
                        let is_enospc = error_msg.contains("No space left on device")
                            || error_msg.contains("ENOSPC")
                            || error_msg.contains("Storage full")
                            || error.is_no_space();

                        if is_enospc {
                            warn!(
                                "Disk {} has insufficient space. err: {:#?}",
                                &self.inner.root, error
                            );
                            self.mark_space_insufficient();
                        } else {
                            error!(
                                "Errors on checking the disk:{} write+read. err: {:#?}",
                                &self.inner.root, error
                            );
                            self.mark_corrupted()?;
                        }
                    }
                },
                Ok(_) => {
                    self.mark_operation_normal();
                }
            }

            tokio::time::sleep(Duration::from_secs(self.inner.healthy_check_interval_sec))
                .instrument_await("sleeping")
                .await;
        }
    }

    fn used_ratio(&self) -> Result<f64> {
        let capacity = self.get_disk_capacity()?;
        let available = self.get_disk_available()?;
        let used = capacity - available;
        let used_ratio = used as f64 / capacity as f64;
        Ok(used_ratio)
    }

    pub fn stat(&self) -> Result<DiskStat> {
        let used_ratio = self.used_ratio()?;
        Ok(DiskStat {
            root: self.root(),
            used_ratio,
        })
    }

    pub fn inc_in_flight_spill_bytes(&self, bytes: u64) {
        self.inner
            .in_flight_spill_bytes
            .update(SeqCst, SeqCst, |current| current.saturating_add(bytes));
    }

    pub fn dec_in_flight_spill_bytes(&self, bytes: u64) {
        self.inner
            .in_flight_spill_bytes
            .update(SeqCst, SeqCst, |current| current.saturating_sub(bytes));
    }

    pub fn bytes_to_reclaim(&self) -> Result<u64> {
        if self.is_corrupted()? {
            return Ok(0);
        }

        let spill = &self.inner.spill_watermarks;
        let capacity = self.get_disk_capacity()?;
        let used = capacity.saturating_sub(self.get_disk_available()?);
        if capacity == 0 || used as f64 / capacity as f64 <= spill.high {
            return Ok(0);
        }
        let mut target_used = (capacity as f64 * spill.low) as u64;
        if target_used as f64 / capacity as f64 >= spill.low {
            target_used = target_used.saturating_sub(1);
        }
        let in_flight = self.inner.in_flight_spill_bytes.load(SeqCst);
        Ok(used.saturating_sub(target_used).saturating_sub(in_flight))
    }

    async fn capacity_check(&self) -> Result<bool> {
        let capacity = self.get_disk_capacity()?;
        let available = self.get_disk_available()?;
        let used = capacity - available;

        GAUGE_LOCAL_DISK_CAPACITY
            .with_label_values(&[&self.inner.root])
            .set(capacity as i64);
        GAUGE_LOCAL_DISK_USED
            .with_label_values(&[&self.inner.root])
            .set(used as i64);

        let used_ratio = used as f64 / capacity as f64;
        GAUGE_LOCAL_DISK_USED_RATIO
            .with_label_values(&[&self.inner.root])
            .set(used_ratio);

        let previous_status = self.is_space_enough()?;

        if previous_status && used_ratio > self.inner.high_watermark as f64 {
            warn!("Disk={} has been unhealthy", &self.inner.root);
            return Ok(false);
        }

        if !previous_status && used_ratio < self.inner.low_watermark as f64 {
            warn!("Disk={} has been healthy.", &self.inner.root);
            self.mark_space_sufficient()?;
            return Ok(true);
        }
        Ok(previous_status)
    }

    async fn write_read_check(&self) -> Result<(), WorkerError> {
        // Bound the server_id to ensure unique if having another instance in the same machine
        let detection_file = "corruption_check.file";
        let write_permit = self.acquire_write_permit().await?;

        self.delete(&detection_file).await?;

        // 10MB data
        let written_data = Bytes::copy_from_slice(&[0u8; 1024 * 1024 * 10]);
        // slow disk if exceeding 5 seconds
        // todo: add disk speed latency metrics to report to coordinator
        let timer = Instant::now();
        let options =
            WriteOptions::with_append_of_direct_io(DataBytes::Direct(written_data.clone()), 0);
        let f = self.write(&detection_file, options);
        timeout(Duration::from_secs(60), f).await??;
        let write_time = timer.elapsed().as_millis();
        drop(write_permit);

        let timer = Instant::now();
        let options = ReadOptions::default().with_read_range(ReadRange::RANGE(0, 1024 * 1024 * 10));
        let read_data = self.read(&detection_file, options).await?;
        let read_data = read_data.freeze();
        let read_time = timer.elapsed().as_millis();

        info!(
            "[{}] Check duration of write/read: {}/{} (millis)",
            &self.inner.root, write_time, read_time
        );

        if written_data != read_data {
            error!(
                "The local disk has been corrupted. path: {}. length(expected/actual): {:?}/{:?}",
                &self.inner.root,
                &written_data.len(),
                &read_data.len()
            );
            return Err(WorkerError::INTERNAL_ERROR);
        }

        Ok(())
    }

    fn get_disk_capacity(&self) -> Result<u64> {
        if let Some(capacity) = self.inner.capacity_ref.get() {
            return Ok(capacity.load(SeqCst));
        }
        Ok(fs2::total_space(&self.inner.root)?)
    }

    fn get_disk_available(&self) -> Result<u64> {
        if let Some(available) = self.inner.available_ref.get() {
            return Ok(available.load(SeqCst));
        }
        Ok(fs2::available_space(&self.inner.root)?)
    }

    pub fn mark_space_sufficient(&self) -> Result<()> {
        GAUGE_LOCAL_DISK_IS_HEALTHY
            .with_label_values(&[&self.inner.root])
            .set(0);
        self.inner.is_space_enough.store(true, SeqCst);
        Ok(())
    }

    pub fn mark_space_insufficient(&self) -> Result<()> {
        GAUGE_LOCAL_DISK_IS_HEALTHY
            .with_label_values(&[&self.inner.root])
            .set(1);
        self.inner.is_space_enough.store(false, SeqCst);
        Ok(())
    }

    pub fn mark_corrupted(&self) -> Result<()> {
        GAUGE_LOCAL_DISK_IS_CORRUPTED
            .with_label_values(&[&self.inner.root])
            .set(1);
        self.inner.is_corrupted.store(true, SeqCst);
        Ok(())
    }

    pub fn mark_operation_abnormal(&self) -> Result<()> {
        self.inner.is_operation_normal.store(false, SeqCst);
        Ok(())
    }

    pub fn mark_operation_normal(&self) -> Result<()> {
        self.inner.is_operation_normal.store(true, SeqCst);
        Ok(())
    }

    fn is_space_enough(&self) -> Result<bool> {
        Ok(self.inner.is_space_enough.load(SeqCst))
    }
}

impl LocalDiskStorage for LocalDisk {
    fn is_healthy(&self) -> Result<bool> {
        if self.inner.is_operation_normal.load(SeqCst) && self.inner.is_space_enough.load(SeqCst) {
            Ok(true)
        } else {
            Ok(false)
        }
    }

    fn is_corrupted(&self) -> Result<bool> {
        Ok(self.inner.is_corrupted.load(SeqCst))
    }
}

#[cfg(test)]
mod test {
    use crate::config::LocalfileStoreConfig;
    use crate::runtime::manager::{create_runtime, RuntimeManager};
    use crate::runtime::Runtime;
    use crate::store::local::local_disk::LocalDisk;
    use crate::store::local::LocalDiskStorage;
    use std::sync::atomic::AtomicU64;
    use std::sync::atomic::Ordering::SeqCst;
    use std::sync::Arc;
    use std::time::Duration;

    #[test]
    #[ignore]
    fn test_capacity_check() -> anyhow::Result<()> {
        let temp_dir = tempfile::tempdir().unwrap();
        let temp_path = temp_dir.path().to_str().unwrap().to_string();
        println!("created the temp file path: {}", &temp_path);

        let mut config = LocalfileStoreConfig::new(vec![temp_path.clone()]);
        config.disk_healthy_check_interval_sec = 2;

        let runtime_manager = RuntimeManager::default();
        let local_disk = LocalDisk::new(&runtime_manager, &temp_path, &config);

        let capacity = Arc::new(AtomicU64::new(100));
        let available = Arc::new(AtomicU64::new(90));

        local_disk.with_capacity(capacity.clone());
        local_disk.with_available(available.clone());

        // case1
        assert!(local_disk.is_healthy()?);

        // case2
        available.store(10, SeqCst);
        awaitility::at_most(Duration::from_secs(5))
            .until(|| local_disk.is_healthy().unwrap() == false);

        // case3
        available.store(90, SeqCst);
        awaitility::at_most(Duration::from_secs(5))
            .until(|| local_disk.is_healthy().unwrap() == true);

        Ok(())
    }

    #[test]
    fn test_capacity_check_behavior() -> anyhow::Result<()> {
        use crate::config::LocalfileStoreConfig;
        use crate::runtime::manager::RuntimeManager;
        use std::sync::atomic::{AtomicU64, Ordering};
        use std::sync::Arc;

        let temp_dir = tempfile::tempdir().unwrap();
        let temp_path = temp_dir.path().to_str().unwrap().to_string();

        let mut config = LocalfileStoreConfig::new(vec![temp_path.clone()]);
        config.disk_high_watermark = 0.75;
        config.disk_low_watermark = 0.5;

        let runtime = create_runtime(1, "");
        let runtime_manager = RuntimeManager::default();
        let local_disk = LocalDisk::new(&runtime_manager, &temp_path, &config);

        let capacity = Arc::new(AtomicU64::new(100));
        let available = Arc::new(AtomicU64::new(30)); // 70 used, 70/100 = 0.7

        local_disk.with_capacity(capacity.clone());
        local_disk.with_available(available.clone());

        for (free, expected_healthy) in [
            (30, true),  // Healthy in the hysteresis band.
            (25, true),  // Exactly at the high watermark does not change state.
            (24, false), // Crossing the high watermark disables writes.
            (24, false), // Repeated checks must not reopen writes.
            (10, false),
            (30, false), // The hysteresis band preserves the unhealthy state.
            (50, false), // Recovery requires strictly below the low watermark.
            (51, true),
            (30, true),  // After recovery, the band preserves the healthy state.
            (24, false), // A second pressure/recovery cycle works as well.
            (51, true),
        ] {
            available.store(free, Ordering::SeqCst);
            let healthy = runtime.block_on(local_disk.capacity_check())?;
            assert_eq!(healthy, expected_healthy, "available capacity: {free}");

            // Apply each result just as schedule_check does before the next check.
            if healthy {
                local_disk.mark_space_sufficient()?;
            } else {
                local_disk.mark_space_insufficient()?;
            }
            assert_eq!(local_disk.is_healthy()?, expected_healthy);
        }

        Ok(())
    }

    #[test]
    fn test_write_limiter_is_scoped_per_data_path() -> anyhow::Result<()> {
        use tokio::time::timeout;

        let first_temp_dir = tempfile::tempdir().unwrap();
        let first_temp_path = first_temp_dir.path().to_str().unwrap().to_string();
        let second_temp_dir = tempfile::tempdir().unwrap();
        let second_temp_path = second_temp_dir.path().to_str().unwrap().to_string();

        let runtime_manager = RuntimeManager::default();
        let mut config =
            LocalfileStoreConfig::new(vec![first_temp_path.clone(), second_temp_path.clone()]);
        config.write_concurrency_per_disk = 1;

        let first_disk = LocalDisk::new(&runtime_manager, &first_temp_path, &config);
        let second_disk = LocalDisk::new(&runtime_manager, &second_temp_path, &config);

        runtime_manager.wait(async {
            let first_permit = first_disk.acquire_write_permit().await?;

            assert!(
                timeout(Duration::from_millis(50), first_disk.acquire_write_permit())
                    .await
                    .is_err(),
                "the same data path must block after exhausting its write permits"
            );

            let second_permit =
                timeout(Duration::from_secs(1), second_disk.acquire_write_permit()).await??;

            drop(first_permit);

            let next_first_permit =
                timeout(Duration::from_secs(1), first_disk.acquire_write_permit()).await??;

            drop(second_permit);
            drop(next_first_permit);
            Ok::<(), anyhow::Error>(())
        })?;

        Ok(())
    }

    #[test]
    fn test_write_read_check_behavior() -> anyhow::Result<()> {
        use crate::config::LocalfileStoreConfig;
        use crate::runtime::manager::RuntimeManager;
        use std::str::FromStr;

        let temp_dir = tempfile::tempdir().unwrap();
        let temp_path = temp_dir.path().to_str().unwrap().to_string();

        let mut config = LocalfileStoreConfig::new(vec![temp_path.clone()]);
        config.disk_high_watermark = 0.8;
        config.disk_low_watermark = 0.5;

        let runtime = create_runtime(1, "");
        let runtime_manager = RuntimeManager::default();
        let local_disk = LocalDisk::new(&runtime_manager, &temp_path, &config);

        runtime.block_on(local_disk.write_read_check())?;

        Ok(())
    }

    #[test]
    fn test_schedule_check_behavior() -> anyhow::Result<()> {
        use crate::config::LocalfileStoreConfig;
        use crate::runtime::manager::RuntimeManager;
        use std::sync::atomic::{AtomicU64, Ordering};
        use std::sync::Arc;
        use std::time::Duration;

        let temp_dir = tempfile::tempdir().unwrap();
        let temp_path = temp_dir.path().to_str().unwrap().to_string();

        let mut config = LocalfileStoreConfig::new(vec![temp_path.clone()]);
        config.disk_high_watermark = 0.8;
        config.disk_low_watermark = 0.5;
        config.disk_healthy_check_interval_sec = 1;

        let runtime = create_runtime(1, "");
        let runtime_manager = RuntimeManager::default();
        let local_disk = LocalDisk::new(&runtime_manager, &temp_path, &config);

        let capacity = Arc::new(AtomicU64::new(100));
        let available = Arc::new(AtomicU64::new(90));
        local_disk.with_capacity(capacity.clone());
        local_disk.with_available(available.clone());

        let local_disk_clone = local_disk.clone();
        let handle = runtime.spawn(async move {
            let mut count = 0;
            loop {
                if count >= 3 {
                    break;
                }
                local_disk_clone.schedule_check().await.ok();
                count += 1;
            }
        });

        awaitility::at_most(Duration::from_secs(3))
            .until(|| local_disk.is_healthy().unwrap() == true);

        available.store(10, Ordering::SeqCst);
        awaitility::at_most(Duration::from_secs(3))
            .until(|| local_disk.is_healthy().unwrap() == false);

        available.store(90, Ordering::SeqCst);
        awaitility::at_most(Duration::from_secs(3))
            .until(|| local_disk.is_healthy().unwrap() == true);

        local_disk.mark_operation_abnormal();
        assert!(!local_disk.is_healthy().unwrap());

        local_disk.mark_operation_normal();
        assert!(local_disk.is_healthy().unwrap());

        drop(handle);

        Ok(())
    }
}
