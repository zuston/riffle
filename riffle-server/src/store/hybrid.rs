// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use crate::app_manager::request_context::{
    AcquireTicketContext, PurgeDataContext, ReadingIndexViewContext, ReadingOptions,
    ReadingViewContext, RegisterAppContext, ReleaseTicketContext, WritingData, WritingViewContext,
};

use crate::config::{Config, HybridStoreConfig, StorageType};
use crate::error::WorkerError;
#[cfg(any(feature = "gcs", feature = "s3"))]
use crate::grpc::protobuf::uniffle::RemoteFile;
use crate::metric::{
    GAUGE_MEMORY_SPILL_IN_FLIGHT_BYTES, GAUGE_MEMORY_SPILL_IN_FLIGHT_BYTES_OF_HUGE_PARTITION,
    GAUGE_MEMORY_SPILL_LOOKUP_MILLIS, GAUGE_MEMORY_SPILL_TO_HDFS, GAUGE_MEMORY_SPILL_TO_LOCALFILE,
    MEMORY_BUFFER_SPILL_BATCH_SIZE_HISTOGRAM, TOTAL_MEMORY_SPILL_BYTES, TOTAL_MEMORY_SPILL_TO_HDFS,
    TOTAL_MEMORY_SPILL_TO_LOCALFILE,
};
#[cfg(feature = "hdfs")]
use crate::store::hdfs::HdfsStore;
use crate::store::localfile::LocalFileStore;
use crate::store::memory::MemoryStore;
#[cfg(any(feature = "gcs", feature = "s3"))]
use crate::store::object::ObjectStore;

use crate::store::{Persistent, RequireBufferResponse, ResponseData, ResponseDataIndex, Store};
use anyhow::{anyhow, Result};

use async_trait::async_trait;
use log::{error, info, warn};
use prometheus::core::Atomic;
use std::any::Any;

use std::collections::VecDeque;
use std::ops::Deref;

use await_tree::InstrumentAwait;
use bytesize::ByteSize;
use fastrace::future::FutureExt;
use once_cell::sync::OnceCell;
use std::str::FromStr;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering::{Relaxed, SeqCst};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex;

use crate::app_manager::application_identifier::ApplicationId;
use crate::app_manager::partition_identifier::PartitionUId;
use crate::app_manager::AppManagerRef;
use crate::config_reconfigure::ReconfigurableConfManager;
use crate::runtime::manager::RuntimeManager;
use crate::store::local::partition_file_spill::{FileSpillManager, LocalSpillHandler};
use crate::store::local::LocalfileStoreStat;
use crate::store::mem::buffer::configured_buffer::ConfiguredMemoryBuffer;
use crate::store::mem::buffer::default_buffer::DefaultMemoryBuffer;
use crate::store::mem::buffer::{BufferType, MemoryBuffer};
use crate::store::mem::capacity::CapacitySnapshot;
use crate::store::spill::hierarchy_event_bus::HierarchyEventBus;
use crate::store::spill::storage_flush_handler::StorageFlushHandler;
use crate::store::spill::storage_select_handler::StorageSelectHandler;
use crate::store::spill::SpillMessage;
use crate::store::ResponseData::Mem;
use tokio::time::Instant;

pub trait PersistentStore: Store + Persistent + Send + Sync + Any {
    fn as_any(&self) -> &dyn Any;
}
impl PersistentStore for LocalFileStore {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

#[cfg(feature = "hdfs")]
impl PersistentStore for HdfsStore {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

#[cfg(any(feature = "gcs", feature = "s3"))]
impl PersistentStore for ObjectStore {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

const DEFAULT_MEMORY_SPILL_MAX_CONCURRENCY: i32 = 20;

pub struct HybridStore {
    pub(crate) hot_store: Arc<MemoryStore<ConfiguredMemoryBuffer>>,

    pub(crate) warm_store: Option<Arc<dyn PersistentStore>>,
    pub(crate) cold_store: Option<Arc<dyn PersistentStore>>,

    config: HybridStoreConfig,

    async_watermark_spill_enable: bool,

    sync_memory_spill_lock: Mutex<()>,
    memory_spill_event_num: AtomicU64,
    // one in_flight bytes lifecycle is bound to the events.
    in_flight_bytes: AtomicU64,

    in_flight_bytes_of_huge_partition: AtomicU64,

    pub(crate) memory_spill_partition_max_threshold: Option<u64>,
    memory_spill_to_cold_threshold_size: Option<u64>,

    pub(crate) runtime_manager: RuntimeManager,

    pub(crate) event_bus: HierarchyEventBus<SpillMessage>,

    app_manager: OnceCell<AppManagerRef>,

    huge_partition_memory_single_buffer_max_spill_size: Option<u64>,
    huge_partition_memory_spill_to_hdfs_threshold_size: Option<u64>,

    // Only for test
    sensitive_watermark_spill_tag: OnceCell<()>,
}

unsafe impl Send for HybridStore {}
unsafe impl Sync for HybridStore {}

impl HybridStore {
    pub fn from(
        config: Config,
        runtime_manager: RuntimeManager,
        reconf_manager: &ReconfigurableConfManager,
    ) -> Self {
        let event_bus = HierarchyEventBus::new(&runtime_manager, &config, reconf_manager);
        let store_type = &config.store_type;
        if !StorageType::contains_memory(&store_type) {
            panic!("Storage type must contains memory.");
        }

        let mut persistent_stores: VecDeque<Arc<dyn PersistentStore>> = VecDeque::with_capacity(2);
        if let Some((backend, conf)) = config.object_store_config() {
            #[cfg(not(any(feature = "gcs", feature = "s3")))]
            panic!(
                "{store_type:?} requires building riffle-server with --features {}",
                format!("{backend:?}").to_lowercase()
            );

            #[cfg(any(feature = "gcs", feature = "s3"))]
            {
                let store = ObjectStore::from(conf.clone());
                assert_eq!(
                    store.backend, backend,
                    "Invalid root for {backend:?} storage"
                );
                persistent_stores.push_back(Arc::new(store));
            }
        }

        if StorageType::contains_hdfs(&store_type) {
            #[cfg(not(feature = "hdfs"))]
            panic!("The binary is not compiled with feature of hdfs! So the storage type can't involve hdfs.");

            #[cfg(feature = "hdfs")]
            let hdfs_store = HdfsStore::from(config.hdfs_store.unwrap(), &runtime_manager);
            #[cfg(feature = "hdfs")]
            persistent_stores.push_back(Arc::new(hdfs_store));
        }

        if StorageType::contains_localfile(&store_type) {
            let localfile_store =
                LocalFileStore::from(config.localfile_store.unwrap(), runtime_manager.clone());
            persistent_stores.push_front(Arc::new(localfile_store));
        }

        let hybrid_conf = config.hybrid_store;
        let memory_spill_to_cold_threshold_size =
            match &hybrid_conf.memory_spill_to_cold_threshold_size {
                Some(v) => Some(ByteSize::from_str(&v.clone()).unwrap().as_u64()),
                _ => None,
            };
        let memory_spill_buffer_max_threshold =
            match &hybrid_conf.memory_single_buffer_max_spill_size {
                Some(v) => Some(ByteSize::from_str(&v.clone()).unwrap().as_u64()),
                _ => None,
            };
        let huge_partition_spill_threshold = &hybrid_conf
            .huge_partition_memory_spill_to_hdfs_threshold_size
            .as_ref()
            .map(|x| ByteSize::from_str(&x).unwrap().as_u64());
        let huge_partition_single_buffer_spill_threshold = hybrid_conf
            .huge_partition_memory_single_buffer_max_spill_size
            .as_ref()
            .map(|value| {
                ByteSize::from_str(value)
                    .unwrap_or_else(|error| {
                        panic!(
                            "Invalid hybrid_store.huge_partition_memory_single_buffer_max_spill_size [{}]: {}",
                            value, error
                        )
                    })
                    .as_u64()
            });
        if huge_partition_spill_threshold.is_none() {
            info!("Huge partition spill to HDFS has been disabled.");
        }
        let async_watermark_spill_enable = hybrid_conf.async_watermark_spill_trigger_enable;

        // Delegate to the memory buffer implementation selected by configuration.
        let mem_store: MemoryStore<ConfiguredMemoryBuffer> =
            MemoryStore::from(config.memory_store.unwrap(), runtime_manager.clone());

        let store = HybridStore {
            hot_store: Arc::new(mem_store),
            warm_store: persistent_stores.pop_front(),
            cold_store: persistent_stores.pop_front(),
            config: hybrid_conf,
            async_watermark_spill_enable,
            sync_memory_spill_lock: Mutex::new(()),
            memory_spill_event_num: Default::default(),
            memory_spill_partition_max_threshold: memory_spill_buffer_max_threshold,
            memory_spill_to_cold_threshold_size,
            runtime_manager,
            event_bus,
            app_manager: OnceCell::new(),
            in_flight_bytes: Default::default(),
            huge_partition_memory_single_buffer_max_spill_size:
                huge_partition_single_buffer_spill_threshold,
            huge_partition_memory_spill_to_hdfs_threshold_size: huge_partition_spill_threshold
                .clone(),
            in_flight_bytes_of_huge_partition: Default::default(),
            sensitive_watermark_spill_tag: Default::default(),
        };
        store
    }

    fn start_spill_event(&self, bytes_size: u64) {
        self.memory_spill_event_num.fetch_add(1, SeqCst);
        self.in_flight_bytes.fetch_add(bytes_size, SeqCst);

        MEMORY_BUFFER_SPILL_BATCH_SIZE_HISTOGRAM.observe(bytes_size as f64);
        TOTAL_MEMORY_SPILL_BYTES.inc_by(bytes_size);
        GAUGE_MEMORY_SPILL_IN_FLIGHT_BYTES.add(bytes_size as i64);
    }

    pub fn finish_spill_event(&self, msg: &SpillMessage) {
        let bytes_size = msg.ctx.data_size;
        self.memory_spill_event_num.fetch_sub(1, SeqCst);
        self.in_flight_bytes.fetch_sub(bytes_size, SeqCst);
        GAUGE_MEMORY_SPILL_IN_FLIGHT_BYTES.sub(bytes_size as i64);

        if let Some(tag) = msg.huge_partition_tag.get() {
            if *tag {
                self.in_flight_bytes_of_huge_partition
                    .fetch_sub(bytes_size, SeqCst);
                GAUGE_MEMORY_SPILL_IN_FLIGHT_BYTES_OF_HUGE_PARTITION.sub(bytes_size as i64);
            }
        }
    }

    fn is_memory_only(&self) -> bool {
        self.cold_store.is_none() && self.warm_store.is_none()
    }

    fn is_localfile(&self, store: &dyn Any) -> bool {
        store.is::<LocalFileStore>()
    }

    #[allow(unused)]
    fn is_hdfs(&self, store: &dyn Any) -> bool {
        #[cfg(feature = "hdfs")]
        return store.is::<HdfsStore>();

        #[cfg(not(feature = "hdfs"))]
        false
    }

    pub fn with_app_manager(&self, app_manager: &AppManagerRef) -> Result<()> {
        self.app_manager.get_or_try_init(|| -> Result<_> {
            self.init_localfile_spill(app_manager)?;
            Ok(app_manager.clone())
        })?;
        Ok(())
    }

    fn init_localfile_spill(&self, app_manager: &AppManagerRef) -> Result<()> {
        let Some(local) = self.localfile_store() else {
            return Ok(());
        };
        let Some(options) = local.spill_options() else {
            return Ok(());
        };
        let Some(remote) = &self.cold_store else {
            warn!("Local async spill disabled, requires a remote store");
            return Ok(());
        };

        let apps = Arc::downgrade(app_manager);
        let handler = Arc::new(LocalSpillHandler::new(
            remote.clone(),
            Box::new(move |id| Some(apps.upgrade()?.get_app(id)?.stats())),
        ));
        let manager = FileSpillManager::new(&self.runtime_manager, options, handler)?;
        local.set_spill_manager(manager)
    }

    pub async fn flush_storage_for_buffer(
        &self,
        spill_message: &SpillMessage,
    ) -> Result<(), WorkerError> {
        if !spill_message.is_valid() {
            return Err(WorkerError::APP_IS_NOT_FOUND);
        }

        let retry_cnt = spill_message.get_retry_counter();
        if retry_cnt >= 3 {
            let app_id = &spill_message.ctx.uid.app_id;
            return Err(WorkerError::SPILL_EVENT_EXCEED_RETRY_MAX_LIMIT(
                app_id.to_string(),
            ));
        }

        let storage_type = spill_message.get_candidate_storage_type();
        if storage_type.is_none() {
            return Err(WorkerError::NO_CANDIDATE_STORE);
        }
        let storage_type = storage_type.unwrap();
        let warm = self
            .warm_store
            .as_ref()
            .ok_or(anyhow!("empty warm store. It should not happen"))?;
        let cold = self.cold_store.as_ref().unwrap_or(warm);
        let candidate_store = if storage_type.is_remote() { cold } else { warm };
        match &storage_type {
            StorageType::LOCALFILE => {
                TOTAL_MEMORY_SPILL_TO_LOCALFILE.inc();
                GAUGE_MEMORY_SPILL_TO_LOCALFILE.inc();
            }
            StorageType::HDFS => {
                TOTAL_MEMORY_SPILL_TO_HDFS.inc();
                GAUGE_MEMORY_SPILL_TO_HDFS.inc();
            }
            _ => {}
        }

        let ctx = spill_message.ctx.clone();
        // when throwing the data lost error, it should fast fail for this partition data.
        let result = candidate_store
            .insert(ctx)
            .instrument_await("inserting into the persistent store, invoking [write]")
            .await;

        match &storage_type {
            StorageType::LOCALFILE => {
                GAUGE_MEMORY_SPILL_TO_LOCALFILE.dec();
            }
            StorageType::HDFS => {
                GAUGE_MEMORY_SPILL_TO_HDFS.dec();
            }
            _ => {}
        }

        let _ = result?;

        Ok(())
    }

    pub async fn select_storage_for_buffer(
        &self,
        spill_message: &SpillMessage,
    ) -> Result<StorageType, WorkerError> {
        let ctx = &spill_message.ctx;
        if !spill_message.is_valid() {
            return Err(WorkerError::APP_IS_NOT_FOUND);
        }
        let spill_size = spill_message.ctx.data_size as i64;

        let warm = self
            .warm_store
            .as_ref()
            .ok_or(anyhow!("empty warm store. It should not happen"))?;

        // if the cold is unhealthy(when the oom occurs), it should fallback to the warm
        let cold = {
            let cold = self.cold_store.as_ref().unwrap_or(warm);
            if !cold.check_health().await? {
                warm
            } else {
                cold
            }
        };

        // Each memory flight goes directly to one tier. Prefer the warm store
        // unless it is unhealthy or the flight exceeds the cold threshold.
        let mut candidate_store = if warm.check_health().await? {
            let cold_spilled_size = self.memory_spill_to_cold_threshold_size.unwrap_or(u64::MAX);
            if cold_spilled_size < spill_size as u64 {
                cold
            } else {
                warm
            }
        } else {
            cold
        };

        let mut reset = false;
        if let Some(huge_partition_spill_threshold) =
            self.huge_partition_memory_spill_to_hdfs_threshold_size
        {
            // Huge partitions can use a separate threshold for the cold store.
            let app_manager = self.app_manager.get();
            if let Some(app_manager) = app_manager {
                let app_id = &ctx.uid.app_id;
                match app_manager.get_app(app_id) {
                    Some(app) => {
                        let huge_partition_tag = app.is_huge_partition(&ctx.uid)?;

                        if spill_message.huge_partition_tag.get().is_none() && huge_partition_tag {
                            spill_message.huge_partition_tag.set(true);
                            self.in_flight_bytes_of_huge_partition
                                .fetch_add(spill_size as u64, SeqCst);
                            GAUGE_MEMORY_SPILL_IN_FLIGHT_BYTES_OF_HUGE_PARTITION.add(spill_size);
                        }

                        if huge_partition_tag && spill_size as u64 > huge_partition_spill_threshold
                        {
                            candidate_store = cold;
                            // REWRITE: expanded if-let-chain into nested ifs for clarity and correctness
                            if let Some(stype) = spill_message.get_candidate_storage_type() {
                                if stype.is_remote()
                                    && spill_message.get_retry_counter() > 1
                                    && warm.check_health().await?
                                    && self.config.huge_partition_fallback_enable
                                {
                                    candidate_store = warm;
                                    info!(
                                        "Fallback to warm after {stype:?} flush failure for {:?}",
                                        &spill_message.ctx.uid
                                    );
                                }
                            }
                            reset = true;
                        }
                    }
                    _ => return Err(WorkerError::APP_IS_NOT_FOUND),
                }
            }
        }

        // Retry a failed warm write on the available cold store.
        if spill_message.get_retry_counter() >= 1 && !reset {
            candidate_store = cold;
        }

        let storage_type = candidate_store.storage_type().await;
        Ok(storage_type)
    }

    // only for tests
    pub fn inc_used(&self, size: i64) -> Result<bool> {
        self.hot_store.inc_used(size)
    }

    pub fn move_allocated_to_used_from_hot_store(&self, size: i64) -> Result<bool> {
        self.hot_store.move_allocated_to_used(size)
    }

    pub fn release_allocated_from_hot_store(&self, size: i64) -> Result<bool> {
        self.hot_store.dec_allocated(size)
    }

    pub fn mem_snapshot(&self) -> Result<CapacitySnapshot> {
        self.hot_store.memory_snapshot()
    }

    fn localfile_store(&self) -> Option<&LocalFileStore> {
        self.warm_store.as_ref()?.as_any().downcast_ref()
    }

    pub fn localfile_stat(&self) -> Result<LocalfileStoreStat> {
        match self.localfile_store() {
            Some(local) => local.stat(),
            None => Ok(Default::default()),
        }
    }

    #[cfg(any(feature = "gcs", feature = "s3"))]
    pub(crate) fn list_remote_files(&self, uid: &PartitionUId) -> Option<Vec<RemoteFile>> {
        let store = self.cold_store.as_ref().or(self.warm_store.as_ref())?;
        store
            .as_any()
            .downcast_ref::<ObjectStore>()?
            .list_remote_files(uid)
    }

    pub async fn get_memory_buffer(
        &self,
        uid: &PartitionUId,
    ) -> Result<Arc<ConfiguredMemoryBuffer>> {
        self.hot_store.get_buffer(uid)
    }

    pub fn get_memory_buffer_size(&self, uid: &PartitionUId) -> Result<u64> {
        self.hot_store.get_buffer_size(uid)
    }

    pub fn get_spill_event_num(&self) -> Result<u64> {
        Ok(self.memory_spill_event_num.load(Relaxed))
    }

    pub(crate) fn get_in_flight_size(&self) -> Result<u64> {
        Ok(self.in_flight_bytes.load(Relaxed))
    }

    pub async fn publish_spill_event(&self, message: SpillMessage) -> Result<()> {
        let size = message.ctx.data_size;
        self.event_bus.publish(message.into()).await?;
        self.start_spill_event(size);
        Ok(())
    }

    pub async fn release_memory_buffer(&self, message: &SpillMessage) -> Result<u64> {
        let uid = &message.ctx.uid;
        self.hot_store
            .clear_spilled_buffer(
                uid.clone(),
                &message.buffer,
                message.flight_id,
                message.ctx.data_size,
            )
            .await
    }

    async fn single_buffer_spill(&self, uid: &PartitionUId) -> Result<u64> {
        let buffer = self.get_memory_buffer(uid).await?;
        self.buffer_spill_impl(uid, buffer).await
    }

    fn single_buffer_spill_threshold(
        &self,
        uid: &PartitionUId,
    ) -> Result<Option<u64>, WorkerError> {
        let Some(huge_partition_threshold) =
            &self.huge_partition_memory_single_buffer_max_spill_size
        else {
            return Ok(self.memory_spill_partition_max_threshold);
        };
        let Some(app_manager) = self.app_manager.get() else {
            return Ok(self.memory_spill_partition_max_threshold);
        };
        let Some(app) = app_manager.get_app(&uid.app_id) else {
            return Ok(self.memory_spill_partition_max_threshold);
        };

        if app.is_huge_partition(uid)? {
            Ok(Some(*huge_partition_threshold))
        } else {
            Ok(self.memory_spill_partition_max_threshold)
        }
    }

    async fn buffer_spill_impl(
        &self,
        uid: &PartitionUId,
        buffer: Arc<ConfiguredMemoryBuffer>,
    ) -> Result<u64> {
        let spill_result = buffer.spill()?;
        if spill_result.is_none() {
            return Ok(0);
        }
        let spill_result = spill_result.unwrap();
        let flight_len = spill_result.flight_len();

        let app_manager_ref = self.app_manager.clone();
        let app_is_exist_func = move |app_id: &ApplicationId| -> bool {
            let app_ref = app_manager_ref.get();
            if app_ref.is_none() {
                return true;
            }
            app_ref.as_ref().unwrap().app_is_exist(&app_id)
        };

        let writing_ctx = WritingViewContext {
            uid: uid.clone(),
            data_blocks: WritingData::Shared(spill_result.blocks()),
            data_size: flight_len,
            app_stats: buffer.app_stats(),
        };
        let message = SpillMessage {
            ctx: writing_ctx,
            buffer,
            app_is_exist_func: Arc::new(app_is_exist_func),
            retry_cnt: Default::default(),
            flight_id: spill_result.flight_id(),
            candidate_store_type: Arc::new(parking_lot::Mutex::new(None)),
            huge_partition_tag: OnceCell::new(),
        };
        self.publish_spill_event(message).await?;

        self.hot_store.mark_buffer_changed(uid.clone()).await;

        Ok(flight_len)
    }

    // Only for test
    pub fn enable_sensitive_watermark_spill(&self) {
        self.sensitive_watermark_spill_tag.set(());
    }

    fn get_memory_used_ratio(&self) -> Result<f32> {
        let snapshot = self.mem_snapshot()?;
        let used = snapshot.used();
        let capacity = snapshot.capacity();
        let allocated = snapshot.allocated();

        let total_in_flight = self.in_flight_bytes.load(SeqCst);

        // if sensitive watermark spill is enabled, it will ignore the huge partition's in flight bytes.
        // this will avoid backpressure for normal partitions due to the slow writing speed of cold storage.
        let sensitive_bytes = if self.config.sensitive_watermark_spill_enable
            || self.sensitive_watermark_spill_tag.get().is_some()
        {
            // self.in_flight_bytes_of_huge_partition.load(SeqCst)
            total_in_flight
        } else {
            0
        };

        let ratio = (used - total_in_flight as i64 + sensitive_bytes as i64) as f32
            / (capacity - allocated) as f32;
        Ok(ratio)
    }

    async fn watermark_spill(&self) -> Result<()> {
        let ratio = self.get_memory_used_ratio()?;
        if ratio < self.config.memory_spill_high_watermark {
            return Ok(());
        }
        info!(
            "[spill] watermark spill triggered: ratio={:.4}, in_flight={}, in_flight_huge={}, snapshot={:?}",
            ratio,
            self.in_flight_bytes.load(Relaxed),
            self.in_flight_bytes_of_huge_partition.load(Relaxed),
            self.mem_snapshot()?
        );

        let timer = Instant::now();

        // expected mem used
        let mem_expected_used =
            (self.hot_store.get_capacity()? as f32 * self.config.memory_spill_low_watermark) as i64;
        // expected mem spill bytes
        let mem_real_used =
            self.hot_store.memory_snapshot()?.used() - self.in_flight_bytes.load(SeqCst) as i64;
        let mem_expected_spill_bytes = mem_real_used - mem_expected_used;

        if mem_expected_spill_bytes <= 0 {
            warn!(
                "[spill] skip: expected_spill_bytes <= 0 (expected_used={}, real_used={}, expected_spill={})",
                mem_expected_used,
                mem_real_used,
                mem_expected_spill_bytes
            );
            return Ok(());
        }

        let buffers = self
            .hot_store
            .lookup_spill_buffers(mem_expected_spill_bytes)
            .await?;
        let lookup_time = timer.elapsed().as_millis();
        info!(
            "[spill] candidates selected in {} ms (expected_used={}, real_used={}, target_spill={})",
            lookup_time,
            mem_expected_used,
            mem_real_used,
            mem_expected_spill_bytes
        );
        GAUGE_MEMORY_SPILL_LOOKUP_MILLIS.set(lookup_time as i64);

        let partition_num = buffers.len();
        let timer = Instant::now();
        let mut flushed_size = 0u64;
        let mut flushed_max = 0u64;
        let mut flushed_min = u64::MAX;
        for (uid, buffer) in buffers {
            let flushed = self.buffer_spill_impl(&uid, buffer).await;
            if flushed.is_err() {
                error!("Errors on making buffer spill. err: {:?}", flushed.err());
                continue;
            }
            let flushed = flushed?;
            if flushed > flushed_max {
                flushed_max = flushed;
            }
            if flushed < flushed_min {
                flushed_min = flushed;
            }
            flushed_size += flushed;
        }
        info!(
            "[spill] async spill scheduled: partitions={}, total_bytes={}, cost={} ms, distribution(max={}, min={})",
            partition_num,
            flushed_size,
            timer.elapsed().as_millis(),
            flushed_max,
            flushed_min
        );
        Ok(())
    }
}

#[async_trait]
impl Store for HybridStore {
    fn initialize(self: Arc<HybridStore>) -> Result<(), WorkerError> {
        self.hot_store.clone().initialize()?;
        for store in self.warm_store.iter().chain(self.cold_store.iter()) {
            store.clone().initialize()?;
        }

        if self.is_memory_only() {
            return Ok(());
        }

        self.event_bus.subscribe(
            StorageSelectHandler::new(&self),
            StorageFlushHandler::new(&self),
        );

        if self.async_watermark_spill_enable {
            let store = self.clone();
            let interval_ms = store.config.async_watermark_spill_trigger_interval_ms;
            if interval_ms <= 0 {
                panic!("Illegal async_watermark_spill_trigger_interval_ms")
            }
            self.runtime_manager.dispatch_runtime.spawn_with_await_tree(
                "async watermark-spill trigger",
                async move {
                    loop {
                        tokio::time::sleep(Duration::from_millis(interval_ms))
                            .instrument_await("sleeping")
                            .await;
                        if let Err(err) = store.watermark_spill().await {
                            error!("Errors on watermark-spill. err: {:?}", err);
                        }
                    }
                },
            );
        }
        Ok(())
    }

    async fn insert(&self, ctx: WritingViewContext) -> Result<(), WorkerError> {
        let store = self.hot_store.clone();
        let uid = ctx.uid.clone();
        let insert_result = store.insert(ctx).await;

        if self.is_memory_only() {
            return insert_result;
        }

        // for single buffer spill
        //
        // maybe the same partition will trigger spill at the same time, the thread
        // safe will be ensured by the buffer self.
        // if the first request has been handled, the following requests will not
        // fast skip this logic.
        if let Some(threshold) = self.single_buffer_spill_threshold(&uid)? {
            let size = self.hot_store.get_buffer_staging_size(&uid)?;
            if size > threshold {
                if let Err(err) = self.single_buffer_spill(&uid).await {
                    warn!(
                        "Errors on single buffer spill. uid: {:?}. err: {:?}",
                        &uid, err
                    );
                }
            }
        }

        if !self.async_watermark_spill_enable {
            if let Ok(_) = self.sync_memory_spill_lock.try_lock() {
                if let Err(err) = self.watermark_spill().await {
                    warn!("Errors on watermark spill. {:?}", err)
                }
            }
        }

        insert_result
    }

    async fn get_data(&self, ctx: ReadingViewContext) -> Result<ResponseData, WorkerError> {
        match ctx.reading_options {
            ReadingOptions::MEMORY_LAST_BLOCK_ID_AND_MAX_SIZE(_, _) => {
                self.hot_store.get_data(ctx).await
            }
            _ => self.warm_store.as_ref().unwrap().get_data(ctx).await,
        }
    }

    async fn get_index(
        &self,
        ctx: ReadingIndexViewContext,
    ) -> Result<ResponseDataIndex, WorkerError> {
        self.warm_store.as_ref().unwrap().get_index(ctx).await
    }

    async fn purge(&self, ctx: &PurgeDataContext) -> Result<()> {
        // TODO: Coordinate app and shuffle purge with queued and in-flight memory and local
        // file spills so late completions cannot recreate purged data or deduct usage twice.
        let app_id = &ctx.get_app_id();
        self.hot_store.purge(ctx).await?;
        info!("Removed data of app:[{}] in hot store", app_id);
        if let Some(store) = &self.warm_store {
            store.purge(ctx).await?;
            info!("Removed data of app:[{}] in warm store", app_id);
        }
        if let Some(store) = &self.cold_store {
            store.purge(ctx).await?;
            info!("Removed data of app:[{}] in cold store", app_id);
        }
        Ok(())
    }

    async fn check_health(&self) -> Result<bool> {
        async fn check_healthy(store: Option<&Arc<dyn PersistentStore>>) -> Result<bool> {
            match store {
                Some(store) => store.check_health().await,
                _ => Ok(true),
            }
        }
        let warm = check_healthy(self.warm_store.as_ref())
            .await
            .unwrap_or(false);
        let cold = check_healthy(self.cold_store.as_ref())
            .await
            .unwrap_or(false);
        Ok(self.hot_store.check_health().await? && warm && cold)
    }

    async fn acquire_ticket(
        &self,
        ctx: AcquireTicketContext,
    ) -> Result<RequireBufferResponse, WorkerError> {
        let uid = &ctx.uid.clone();
        self.hot_store
            .acquire_ticket(ctx)
            .instrument_await(format!("requiring buffers. uid: {:?}", uid))
            .await
    }

    async fn release_ticket(&self, ctx: ReleaseTicketContext) -> Result<i64, WorkerError> {
        self.hot_store.release_ticket(ctx).await
    }

    fn register_app(&self, ctx: RegisterAppContext) -> Result<()> {
        self.hot_store.register_app(ctx.clone())?;
        if self.warm_store.is_some() {
            self.warm_store
                .as_ref()
                .unwrap()
                .register_app(ctx.clone())?;
        }
        if self.cold_store.is_some() {
            self.cold_store
                .as_ref()
                .unwrap()
                .register_app(ctx.clone())?;
        }
        Ok(())
    }

    async fn storage_type(&self) -> StorageType {
        unimplemented!()
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use crate::app_manager::request_context::ReadingOptions::MEMORY_LAST_BLOCK_ID_AND_MAX_SIZE;
    use crate::app_manager::request_context::{
        ReadingIndexViewContext, ReadingOptions, ReadingViewContext, RpcType, WritingViewContext,
    };
    use crate::config::{
        Config, HybridStoreConfig, LocalfileStoreConfig, MemoryStoreConfig, StorageType,
    };

    use crate::store::hybrid::HybridStore;
    use crate::store::ResponseData::Mem;
    use crate::store::{Block, ResponseData, ResponseDataIndex, Store};
    use bytes::{Buf, Bytes};

    use std::any::Any;
    use std::collections::{HashSet, VecDeque};

    use std::sync::atomic::Ordering::SeqCst;
    use std::sync::Arc;
    use std::thread;

    use crate::app_manager::partition_identifier::PartitionUId;
    use crate::config_reconfigure::ReconfigurableConfManager;
    use serde::de::Unexpected::Seq;
    use std::time::Duration;

    #[test]
    fn type_downcast_check() {
        trait Fruit {}

        struct Banana {}
        impl Fruit for Banana {}

        struct Apple {}
        impl Fruit for Apple {}

        fn is_apple(store: &dyn Any) -> bool {
            store.is::<Apple>()
        }

        assert_eq!(true, is_apple(&Apple {}));
        assert_eq!(false, is_apple(&Banana {}));

        let boxed_apple = Box::new(Apple {});
        assert_eq!(true, is_apple(&*boxed_apple));
        assert_eq!(false, is_apple(&boxed_apple));
    }

    #[test]
    fn test_only_memory() {
        let mut config = Config::default();
        config.memory_store = Some(MemoryStoreConfig::new("20M".to_string()));
        config.hybrid_store = HybridStoreConfig::new(0.8, 0.2, None);
        config.store_type = StorageType::MEMORY;
        let reconf_manager = ReconfigurableConfManager::new(&config, None).unwrap();
        let store = Arc::new(HybridStore::from(
            config,
            Default::default(),
            &reconf_manager,
        ));
        store.clone().initialize().unwrap();

        let runtime = store.runtime_manager.clone();
        assert_eq!(true, runtime.wait(store.check_health()).unwrap());
    }

    #[test]
    fn test_vec_pop() {
        let mut stores = VecDeque::with_capacity(2);
        stores.push_back(1);
        stores.push_back(2);
        assert_eq!(1, stores.pop_front().unwrap());
        assert_eq!(2, stores.pop_front().unwrap());
        assert_eq!(None, stores.pop_front());
    }

    fn start_store(
        memory_single_buffer_max_spill_size: Option<String>,
        memory_capacity: String,
    ) -> Arc<HybridStore> {
        let data = b"hello world!";
        let _data_len = data.len();

        let temp_dir = tempfile::tempdir().unwrap();
        let temp_path = temp_dir.path().to_str().unwrap().to_string();
        println!("init local file path: {}", temp_path);

        let mut config = Config::default();
        config.memory_store = Some(MemoryStoreConfig::new(memory_capacity));
        config.localfile_store = Some(LocalfileStoreConfig::new(vec![temp_path]));
        config.hybrid_store = HybridStoreConfig::new(0.8, 0.2, memory_single_buffer_max_spill_size);
        config.store_type = StorageType::MEMORY_LOCALFILE;

        // The hybrid store will flush the memory data to file when
        // the data reaches the number of 4
        let reconf_manager = ReconfigurableConfManager::new(&config, None).unwrap();
        let store = Arc::new(HybridStore::from(
            config,
            Default::default(),
            &reconf_manager,
        ));
        store
    }

    pub async fn write_some_data(
        store: Arc<HybridStore>,
        uid: PartitionUId,
        data_len: i32,
        data: &[u8; 12],
        batch_size: i64,
    ) -> Vec<i64> {
        let mut block_ids = vec![];
        let app_stats = crate::app_manager::app_stats::AppStats::default();
        for i in 0..batch_size {
            block_ids.push(i);
            let writing_ctx = WritingViewContext::new_with_size(
                uid.clone(),
                vec![Block {
                    block_id: i,
                    length: data_len as i32,
                    uncompress_length: 100,
                    crc: 0,
                    data: Bytes::copy_from_slice(data),
                    task_attempt_id: 0,
                }],
                data_len as u64,
                app_stats.clone(),
            );
            let _ = store.inc_used(data_len as i64);
            let _ = store.insert(writing_ctx).await;
        }

        block_ids
    }

    #[test]
    fn sensitive_watermark_spill_test() -> anyhow::Result<()> {
        // todo: add tests
        Ok(())
    }

    #[test]
    fn single_buffer_spill_test() -> anyhow::Result<()> {
        let data = b"hello world!";
        let data_len = data.len();

        let store = start_store(
            Some("1".to_string()),
            ((data_len * 10000) as i64).to_string(),
        );
        store.clone().initialize().unwrap();

        let runtime = store.runtime_manager.clone();

        let uid = PartitionUId::new(&Default::default(), 0, 0);
        let expected_block_ids = runtime.wait(write_some_data(
            store.clone(),
            uid.clone(),
            data_len as i32,
            data,
            100,
        ));

        thread::sleep(Duration::from_secs(1));

        // read from memory and then from localfile
        let response_data = runtime.wait(store.get_data(ReadingViewContext::new(
            uid.clone(),
            MEMORY_LAST_BLOCK_ID_AND_MAX_SIZE(-1, 1024 * 1024 * 1024),
            RpcType::GRPC,
        )))?;

        let mut accepted_block_ids: HashSet<i64> = HashSet::new();
        for segment in response_data.from_memory().shuffle_data_block_segments {
            accepted_block_ids.insert(segment.block_id);
        }

        let local_index_data = runtime.wait(store.get_index(ReadingIndexViewContext {
            partition_id: uid.clone(),
        }))?;

        match local_index_data {
            ResponseDataIndex::Local(index) => {
                let mut index_bytes = index.index_data.freeze();
                while index_bytes.has_remaining() {
                    // index_bytes_holder.put_i64(next_offset);
                    // index_bytes_holder.put_i32(length);
                    // index_bytes_holder.put_i32(uncompress_len);
                    // index_bytes_holder.put_i64(crc);
                    // index_bytes_holder.put_i64(block_id);
                    // index_bytes_holder.put_i64(task_attempt_id);
                    index_bytes.get_i64();
                    index_bytes.get_i32();
                    index_bytes.get_i32();
                    index_bytes.get_i64();
                    let id = index_bytes.get_i64();
                    index_bytes.get_i64();

                    accepted_block_ids.insert(id);
                }
            }
        }

        let mut accepted_block_ids = accepted_block_ids.into_iter().collect::<Vec<i64>>();
        accepted_block_ids.sort();
        assert_eq!(accepted_block_ids, expected_block_ids);

        Ok(())
    }

    #[tokio::test]
    async fn get_data_from_localfile() {
        let data = b"hello world!";
        let data_len = data.len();

        let store = start_store(Some("1B".to_string()), ((data_len * 1) as i64).to_string());
        store.clone().initialize().unwrap();

        let uid = PartitionUId::new(&Default::default(), 0, 0);
        write_some_data(store.clone(), uid.clone(), data_len as i32, data, 400).await;
        awaitility::at_most(Duration::from_secs(10))
            .until(|| store.in_flight_bytes.load(SeqCst) == 0);

        // case1: all data has been flushed to localfile. the data in memory should be empty
        let last_block_id = -1;
        let reading_view_ctx = ReadingViewContext::new(
            uid.clone(),
            ReadingOptions::MEMORY_LAST_BLOCK_ID_AND_MAX_SIZE(last_block_id, data_len as i64),
            RpcType::GRPC,
        );

        let read_data = store.get_data(reading_view_ctx).await;
        if read_data.is_err() {
            panic!();
        }
        let read_data = read_data.unwrap();
        match read_data {
            Mem(mem_data) => {
                awaitility::at_most(Duration::from_secs(2))
                    .until(|| mem_data.shuffle_data_block_segments.len() == 0);
            }
            _ => panic!(),
        }

        // case2: read data from localfile
        // 1. read index file
        // 2. read data
        let index_view_ctx = ReadingIndexViewContext {
            partition_id: uid.clone(),
        };
        match store.get_index(index_view_ctx).await.unwrap() {
            ResponseDataIndex::Local(index) => {
                let mut index_data = index.index_data.freeze();
                while index_data.has_remaining() {
                    let offset = index_data.get_i64();
                    let length = index_data.get_i32();
                    let _uncompress = index_data.get_i32();
                    let _crc = index_data.get_i64();
                    let _block_id = index_data.get_i64();
                    let _task_id = index_data.get_i64();

                    let reading_view_ctx = ReadingViewContext::new(
                        uid.clone(),
                        ReadingOptions::FILE_OFFSET_AND_LEN(offset, length as i64),
                        RpcType::GRPC,
                    );
                    println!("reading. offset: {:?}. len: {:?}", offset, length);
                    let read_data = store.get_data(reading_view_ctx).await.unwrap();
                    match read_data {
                        ResponseData::Local(local_data) => {
                            assert_eq!(Bytes::copy_from_slice(data), local_data.data.freeze());
                        }
                        _ => panic!(),
                    }
                }
            }
        }
    }

    #[tokio::test]
    async fn test_localfile_disk_corrupted() {
        // when the local disk is corrupted, the data will be aborted.
        // Anyway, this partition's data should be not reserved on the memory to effect other
        // apps
    }

    #[test]
    fn test_insert_and_get_from_memory() {
        let data = b"hello world!";
        let data_len = data.len();

        let store = start_store(None, ((data_len * 1) as i64).to_string());
        let runtime = store.runtime_manager.clone();

        let uid = PartitionUId::new(&Default::default(), 0, 0);
        runtime.wait(write_some_data(
            store.clone(),
            uid.clone(),
            data_len as i32,
            data,
            4,
        ));
        let mut last_block_id = -1;
        // read data one by one
        for idx in 0..=10 {
            let reading_view_ctx = ReadingViewContext::new(
                uid.clone(),
                ReadingOptions::MEMORY_LAST_BLOCK_ID_AND_MAX_SIZE(last_block_id, data_len as i64),
                RpcType::GRPC,
            );

            let read_data = runtime.wait(store.get_data(reading_view_ctx));
            if read_data.is_err() {
                panic!();
            }

            match read_data.unwrap() {
                Mem(mem_data) => {
                    if idx >= 4 {
                        println!(
                            "idx: {}, len: {}",
                            idx,
                            mem_data.shuffle_data_block_segments.len()
                        );
                        continue;
                    }
                    assert_eq!(Bytes::copy_from_slice(data), mem_data.data.freeze());
                    let segments = mem_data.shuffle_data_block_segments;
                    assert_eq!(1, segments.len());
                    last_block_id = segments.get(0).unwrap().block_id;
                }
                _ => panic!(),
            }
        }
    }
}
