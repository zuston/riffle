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

use crate::app_manager::request_context::ReadingOptions::FILE_OFFSET_AND_LEN;
use crate::app_manager::request_context::{
    AcquireTicketContext, PurgeDataContext, ReadingIndexViewContext, ReadingOptions,
    ReadingViewContext, RegisterAppContext, ReleaseTicketContext, RpcType, WritingViewContext,
};
use crate::config::{FileSpillOptions, LocalfileStoreConfig, StorageType, UrpcNetEngine};
use crate::error::WorkerError;
use crate::metric::{
    GAUGE_LOCALFILE_SPILL_PARTITION_LOCK_WAITING_NUMBER, GAUGE_LOCAL_DISK_SERVICE_USED,
    LCOALFILE_GET_DATA_RPC_LATENCY_HISTOGRAM_WITH_DATA_BYTES,
    LOCALFILE_GET_DATA_RPC_SIZE_HISTOGRAM, RPC_BATCH_BYTES_OPERATION,
    RPC_BATCH_DATA_BYTES_HISTOGRAM, TOTAL_DETECTED_LOCALFILE_IN_CONSISTENCY, TOTAL_LOCALFILE_USED,
};
use crate::store::ResponseDataIndex::Local;
use crate::store::{
    Block, DataBytes, LocalDataIndex, PartitionedLocalData, Persistent, RequireBufferResponse,
    ResponseData, ResponseDataIndex, Store,
};
use std::cmp::{min, Reverse};
use std::default::Default;
use std::fs;
use std::path::Path;

use anyhow::{anyhow, Context, Result};
use async_trait::async_trait;
use await_tree::InstrumentAwait;
use bytes::Bytes;

use log::{debug, error, info, warn};

use crate::app_manager::app_stats::AppStats;
use crate::app_manager::partition_identifier::PartitionUId;
use crate::composed_bytes::ComposedBytes;
use crate::ddashmap::DDashMap;
use crate::runtime::manager::RuntimeManager;
use crate::store::index_codec::{IndexCodec, INDEX_BLOCK_SIZE};
use crate::store::local::local_disk::LocalDisk;
use crate::store::local::options::{CreateOptions, WriteOptions};
use crate::store::local::partition_file::{FilePath, PartitionFile, PartitionFiles};
use crate::store::local::partition_file_spill::FileSpillManagerRef;
use crate::store::local::read_options::{AheadOptions, IoMode, ReadOptions, ReadRange};
use crate::store::local::{LocalDiskStorage, LocalIO, LocalfileStoreStat};
use crate::util;
use dashmap::mapref::entry::Entry;
use once_cell::sync::OnceCell;
use prometheus::IntGauge;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex;
use tokio::time::Instant;

type PartitionHandles = DDashMap<PartitionUId, Arc<LocalPartitionHandle>>;

struct LocalPartitionHandle {
    // The configured disk list is fixed for the lifetime of the store.
    disk_index: usize,
    files: PartitionFiles,
    write_lock: Mutex<()>,
}

#[derive(Default)]
struct DiskSpillCandidates {
    bytes_to_reclaim: u64,
    files: Vec<(u64, PartitionFile, Arc<LocalPartitionHandle>)>,
}

struct PartitionLockWaitMetricsMonitor(IntGauge);

impl PartitionLockWaitMetricsMonitor {
    fn new(gauge: IntGauge) -> Self {
        gauge.inc();
        Self(gauge)
    }
}

impl Drop for PartitionLockWaitMetricsMonitor {
    fn drop(&mut self) {
        self.0.dec();
    }
}

pub struct LocalFileStore {
    local_disks: Arc<[LocalDisk]>,
    min_number_of_available_disks: i32,
    runtime_manager: RuntimeManager,
    partition_handles: Arc<PartitionHandles>,

    spill_manager: OnceCell<FileSpillManagerRef>,

    // just control whether to use the direct_io for append operations.
    // for the read, this is determined by the client side.
    direct_io_append_enable: bool,

    conf: LocalfileStoreConfig,
}

impl Persistent for LocalFileStore {}

unsafe impl Send for LocalFileStore {}
unsafe impl Sync for LocalFileStore {}

impl LocalFileStore {
    // only for test cases
    pub fn new(local_disks: Vec<String>) -> Self {
        let mut config = LocalfileStoreConfig::new(local_disks);
        config.direct_io_append_enable = false;
        Self::from(config, RuntimeManager::default())
    }

    pub fn stat(&self) -> Result<LocalfileStoreStat> {
        let mut stats = vec![];
        for local_disk in self.local_disks.iter() {
            let stat = local_disk.stat()?;
            stats.push(stat);
        }
        Ok(LocalfileStoreStat { stats })
    }

    pub(super) fn spill_options(&self) -> Option<FileSpillOptions> {
        self.conf
            .async_spill
            .filter(|options| options.spill_on_file_size || options.spill_on_disk_pressure)
    }

    pub(super) fn set_spill_manager(&self, manager: FileSpillManagerRef) -> Result<()> {
        self.spill_manager
            .set(manager.clone())
            .map_err(|_| anyhow!("Local file spill manager already initialized"))?;

        // loop for the spill on disk available space pressure
        if self
            .spill_options()
            .is_some_and(|opts| opts.spill_on_disk_pressure)
        {
            self.loop_on_disk_pressure_spill(&manager);
        }
        Ok(())
    }

    pub fn from(
        mut localfile_config: LocalfileStoreConfig,
        runtime_manager: RuntimeManager,
    ) -> Self {
        if let Some(options) = localfile_config.async_spill {
            if options.spill_on_file_size {
                assert!(
                    localfile_config
                        .single_partition_file_size_threshold
                        .is_some(),
                    "spill_on_file_size requires single_partition_file_size_threshold"
                );
            } else {
                localfile_config.single_partition_file_size_threshold = None;
            }
        }

        let mut local_disks = vec![];
        for path in &localfile_config.data_paths {
            GAUGE_LOCALFILE_SPILL_PARTITION_LOCK_WAITING_NUMBER.with_label_values(&[path]);
            if localfile_config.launch_purge_enable {
                info!("Launch purging for [{}]...", path.as_str());
                if let Err(e) = LocalFileStore::remove_dir_children(path.as_str()) {
                    panic!(
                        "Errors on clear up children files of path: {:?}. err: {:#?}",
                        path.as_str(),
                        e
                    );
                }
            }
            local_disks.push(LocalDisk::new(&runtime_manager, &path, &localfile_config));
        }

        let len = local_disks.len();
        if len <= 0 {
            panic!("Must specify at least one local disk path!")
        }

        let min_number_of_available_disks = match localfile_config.min_number_of_available_disks {
            Some(value) => min(len as i32, value),
            _ => len as i32,
        };

        info!("Initializing localfile store with the disk paths: [{:?}] and min_number_of_available_disks: [{}]",
            &localfile_config.data_paths, min_number_of_available_disks);

        LocalFileStore {
            local_disks: local_disks.into(),
            min_number_of_available_disks,
            runtime_manager,
            partition_handles: Default::default(),
            spill_manager: OnceCell::new(),
            direct_io_append_enable: localfile_config.direct_io_append_enable,
            conf: localfile_config,
        }
    }

    fn remove_dir_children(parent: &str) -> Result<()> {
        for entry in std::fs::read_dir(parent)? {
            let entry = entry?;
            let file_type = entry.file_type()?;
            if file_type.is_dir() {
                std::fs::remove_dir_all(entry.path())?;
                continue;
            }
            if file_type.is_file() {
                std::fs::remove_file(entry.path())?;
                continue;
            }
        }
        Ok(())
    }

    fn gen_relative_path_for_app(app_id: &str) -> String {
        format!("{}/", app_id)
    }

    fn gen_relative_path_for_shuffle(app_id: &str, shuffle_id: i32) -> String {
        format!("{}/{}/", app_id, shuffle_id)
    }

    fn healthy_check(&self) -> Result<bool> {
        let mut available = 0;
        for local_disk in self.local_disks.iter() {
            if local_disk.is_healthy()? && !local_disk.is_corrupted()? {
                available += 1;
            }
        }

        debug!(
            "disk: available={}, healthy_check_min={}",
            available, self.min_number_of_available_disks
        );
        Ok(available >= self.min_number_of_available_disks)
    }

    fn select_disk_index(&self, uid: &PartitionUId) -> Result<usize, WorkerError> {
        let hash_value = PartitionUId::get_hash(uid);

        let mut candidates = vec![];
        for (index, local_disk) in self.local_disks.iter().enumerate() {
            if !local_disk.is_corrupted()? && local_disk.is_healthy()? {
                candidates.push(index);
            }
        }

        let len = candidates.len();
        if len == 0 {
            error!("There is no available local disk!");
            return Err(WorkerError::NO_AVAILABLE_LOCAL_DISK);
        }

        let index = (hash_value % len as u64) as usize;
        Ok(candidates[index])
    }

    async fn data_insert(
        &self,
        uid: PartitionUId,
        blocks: Vec<&Block>,
        app_stats: AppStats,
    ) -> Result<(), WorkerError> {
        let handle = match self.partition_handles.entry(uid.clone()) {
            Entry::Vacant(entry) => {
                let disk_index = self.select_disk_index(&uid)?;
                let new_handle = Arc::new(LocalPartitionHandle {
                    disk_index,
                    files: PartitionFiles::new(
                        self.local_disks[disk_index].clone(),
                        &uid,
                        self.conf
                            .single_partition_file_size_threshold
                            .map(|size| size.as_u64()),
                    ),
                    write_lock: Mutex::new(()),
                });
                entry.insert(new_handle.clone());
                new_handle
            }
            Entry::Occupied(entry) => entry.get().clone(),
        };

        let local_disk = &self.local_disks[handle.disk_index];
        let _partition_write_lock = {
            let _waiting = PartitionLockWaitMetricsMonitor::new(
                GAUGE_LOCALFILE_SPILL_PARTITION_LOCK_WAITING_NUMBER
                    .with_label_values(&[&local_disk.root()]),
            );
            handle
                .write_lock
                .lock()
                .instrument_await(format!("waiting the localfile partition lock. {:?}", &uid))
                .await
        };
        if local_disk.is_corrupted()? {
            return Err(WorkerError::PARTIAL_DATA_LOST(local_disk.root()));
        }

        if !local_disk.is_healthy()? {
            return Err(WorkerError::LOCAL_DISK_UNHEALTHY(local_disk.root()));
        }

        let file = handle.files.get_writable_file()?;
        let FilePath {
            data_path: data_file_path,
            index_path: index_file_path,
        } = file.to_paths()?;
        let next_offset = file.file_stats().get_data_len();
        let shuffle_file_format = self.as_format(blocks, next_offset as i64)?;
        let options = if self.direct_io_append_enable {
            WriteOptions::with_append_of_direct_io(shuffle_file_format.data, next_offset)
        } else {
            WriteOptions::with_append_of_buffer_io(shuffle_file_format.data)
        };

        let disk_write_permit = local_disk
            .acquire_write_permit()
            .instrument_await(format!(
                "waiting for the disk write permit: {}",
                local_disk.root()
            ))
            .await?;

        if local_disk.is_corrupted()? {
            return Err(WorkerError::PARTIAL_DATA_LOST(local_disk.root()));
        }

        if !local_disk.is_healthy()? {
            return Err(WorkerError::LOCAL_DISK_UNHEALTHY(local_disk.root()));
        }

        if file.storage_id() == 0 && next_offset == 0 {
            if let Some(path) = Path::new(&data_file_path).parent() {
                let path = format!("{}/", path.to_str().unwrap()).as_str().to_owned();
                local_disk
                    .create(path.as_str(), CreateOptions::DIR)
                    .instrument_await(format!("creating the directory: {}", path.as_str()))
                    .await?;
            }
        }

        let append_future = local_disk.write(&data_file_path, options);
        append_future
            .instrument_await(format!(
                "data flushing with {} bytes. path: {}",
                shuffle_file_format.len, &data_file_path
            ))
            .await?;
        let index_bytes_len = shuffle_file_format.index.len();
        local_disk
            .write(
                &index_file_path,
                WriteOptions::with_append_of_buffer_io(shuffle_file_format.index),
            )
            .instrument_await(format!(
                "index flushing with {} bytes. path: {}",
                index_bytes_len, &index_file_path
            ))
            .await?;

        let data_len = shuffle_file_format.len as u64;
        let index_len = index_bytes_len as u64;

        // commit the partition file stats
        file.commit_write((data_len, index_len).into())?;

        // update metrics
        TOTAL_LOCALFILE_USED.inc_by(data_len);
        GAUGE_LOCAL_DISK_SERVICE_USED
            .with_label_values(&[&local_disk.root()])
            .add(data_len as i64);

        app_stats.inc_localfile(data_len);
        drop(disk_write_permit);

        // spill on the file size
        if let Some(manager) = self.spill_manager.get() {
            if file.is_read_only() {
                Self::trigger_spill(manager, file);
            }
        }

        Ok(())
    }

    fn trigger_spill(spill_manager: &FileSpillManagerRef, file: PartitionFile) -> bool {
        // The local write is already committed. A queue error must not replay it.
        if let Err(err) = spill_manager.add(file) {
            let file = err.into_inner();
            error!(
                "Failed to enqueue local spill for {} storage ID {}",
                file.uid(),
                file.storage_id()
            );
            return false;
        }
        true
    }

    fn loop_on_disk_pressure_spill(&self, manager: &FileSpillManagerRef) {
        // Each disk owns I/O runtimes. Do not keep them alive between scans.
        let disks = Arc::downgrade(&self.local_disks);
        let handles = Arc::downgrade(&self.partition_handles);
        let manager = Arc::downgrade(manager);
        self.runtime_manager.default_runtime.spawn_with_await_tree(
            "localfile disk pressure spill",
            async move {
                loop {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    let (Some(disks), Some(handles), Some(manager)) =
                        (disks.upgrade(), handles.upgrade(), manager.upgrade())
                    else {
                        break;
                    };
                    // Keep filesystem queries and sorting off the runtime threads.
                    // Await each round so two scans never spend the same disk budget.
                    if let Err(err) = tokio::task::spawn_blocking(move || {
                        Self::spill_on_disk_pressure(&disks, &handles, &manager);
                    })
                    .await
                    {
                        error!("Disk pressure spill task failed: {err}");
                    }
                }
            },
        );
    }

    fn collect_spill_candidates(
        disks: &[LocalDisk],
        handles: &PartitionHandles,
    ) -> Vec<DiskSpillCandidates> {
        let mut candidates = Vec::with_capacity(disks.len());
        for disk in disks {
            // Space pressure itself makes a disk unhealthy, but it can still be read.
            let mut target = DiskSpillCandidates::default();
            if !disk.is_corrupted().unwrap_or(true) {
                match disk.bytes_to_reclaim() {
                    Ok(bytes) => target.bytes_to_reclaim = bytes,
                    Err(err) => warn!("Failed to check disk {}: {err:#}", disk.root()),
                }
            }
            candidates.push(target);
        }
        if candidates.iter().all(|disk| disk.bytes_to_reclaim == 0) {
            return Vec::new();
        }

        // Cache the sort key while collecting candidates for all disks in one pass.
        for entry in handles.iter() {
            let handle = entry.value();
            let disk = &mut candidates[handle.disk_index];
            if disk.bytes_to_reclaim == 0 {
                continue;
            }
            if let Some(file) = handle.files.get_spillable_file() {
                let size = file.file_stats().get_data_len();
                disk.files.push((size, file, handle.clone()));
            }
        }
        candidates
    }

    fn spill_on_disk_pressure(
        disks: &[LocalDisk],
        handles: &PartitionHandles,
        manager: &FileSpillManagerRef,
    ) {
        for mut disk in Self::collect_spill_candidates(disks, handles) {
            disk.files
                .sort_unstable_by_key(|(size, _, _)| Reverse(*size));
            let mut remaining = disk.bytes_to_reclaim;
            for (_, file, handle) in disk.files {
                if remaining == 0 {
                    break;
                }
                // The partition may have been purged or replaced since the scan.
                let Some(current) = handles.get(file.uid()) else {
                    continue;
                };
                if !Arc::ptr_eq(current.value(), &handle) {
                    continue;
                }
                let Ok(_guard) = handle.write_lock.try_lock() else {
                    continue;
                };
                if !file.mark_readonly() {
                    continue;
                }
                // A writer may have appended more data since selection.
                let bytes = file.file_stats().get_data_len();
                if !Self::trigger_spill(manager, file) {
                    // The unbounded spill queue is closed. Leave other files writable.
                    return;
                }
                remaining = remaining.saturating_sub(bytes);
            }
        }
    }

    fn delete_all_files(dir: &Path) -> Result<()> {
        let entries = fs::read_dir(dir)?;
        for entry in entries {
            let path = entry?.path();
            if path.is_file() {
                fs::remove_file(&path)?;
            }
        }
        Ok(())
    }

    // To detect the index consistency with data file len for debug.
    pub(crate) fn detect_index_inconsistency(
        data: &Bytes,
        data_file_len: i64,
        root: &String,
        index_file_path: &String,
        data_file_path: &String,
    ) -> Result<bool> {
        let last_block_raw_bytes = data.slice(data.len() - INDEX_BLOCK_SIZE..);
        match IndexCodec::decode(last_block_raw_bytes) {
            Ok(index_block) => {
                let index_indicated_data_len = index_block.offset + index_block.length as i64;
                if data_file_len != index_indicated_data_len {
                    TOTAL_DETECTED_LOCALFILE_IN_CONSISTENCY.inc();
                    let timestamp = util::now_timestamp_as_millis();
                    warn!("Attention: index indicated data len:{} != recorded data len:{}. root: {}. index path: {}. data path: {}. timestamp: {}",
                            index_indicated_data_len, data_file_len, root, &index_file_path, &data_file_path, timestamp);
                    let main_dir = Path::new("/tmp/riffle-detection");
                    if !main_dir.exists() {
                        fs::create_dir(main_dir)?;
                    }
                    // clear the previous file.
                    LocalFileStore::delete_all_files(main_dir)?;

                    let index_target_file_name = format!(
                        "{}/{}-{}",
                        &main_dir.to_string_lossy(),
                        &index_file_path.replace("/", "-"),
                        timestamp
                    );
                    let data_target_file_name = format!(
                        "{}/{}-{}",
                        &main_dir.to_string_lossy(),
                        &data_file_path.replace("/", "-"),
                        timestamp
                    );

                    fs::copy(
                        &Path::new(&format!("{}/{}", root, index_file_path)),
                        &Path::new(index_target_file_name.as_str()),
                    )?;
                    if data_file_len < 1024 * 1024 * 1024 {
                        fs::copy(
                            &Path::new(&format!("{}/{}", root, data_file_path)),
                            &Path::new(data_target_file_name.as_str()),
                        )?;
                    } else {
                        error!("Ignore copying data file due to the too large file. data_file_path: {}", &data_file_path);
                    }

                    return Ok(false);
                }
            }
            Err(err) => {
                error!("Errors on decoding the raw block. {:?}", err);
                return Ok(false);
            }
        }

        Ok(true)
    }

    fn access_observe(size: usize, latency: f64) {
        let bucket = match size {
            0..=1024000 => "0-1m",
            _ => "1m+",
        };
        LCOALFILE_GET_DATA_RPC_LATENCY_HISTOGRAM_WITH_DATA_BYTES
            .with_label_values(&[bucket])
            .observe(latency);
        LOCALFILE_GET_DATA_RPC_SIZE_HISTOGRAM
            .with_label_values(&[bucket])
            .observe(size as f64);
    }
}

#[async_trait]
impl Store for LocalFileStore {
    fn initialize(self: Arc<Self>) -> Result<(), WorkerError> {
        Ok(())
    }

    async fn insert(&self, ctx: WritingViewContext) -> Result<(), WorkerError> {
        let blocks = ctx.data_blocks.as_persistent_blocks();
        if blocks.is_empty() {
            return Ok(());
        }

        self.data_insert(ctx.uid, blocks, ctx.app_stats)
            .instrument_await("data insert")
            .await
    }

    async fn get_data(&self, ctx: ReadingViewContext) -> Result<ResponseData, WorkerError> {
        let timer = Instant::now();
        let uid = ctx.uid;
        let rpc_source = ctx.rpc_source;
        let io_mode = ctx.io_mode;
        let (offset, len) = match ctx.reading_options {
            FILE_OFFSET_AND_LEN(offset, len) => (
                u64::try_from(offset).context("Negative local file offset")?,
                u64::try_from(len).context("Negative local file length")?,
            ),
            _ => (0, 0),
        };

        if len == 0 {
            warn!("There is no data in localfile for [{:?}]", &uid);
            return Ok(ResponseData::Local(PartitionedLocalData {
                data: Default::default(),
            }));
        }

        // Own the handle so asynchronous reads never retain a shard lock.
        let handle = self
            .partition_handles
            .get(&uid)
            .map(|entry| Arc::clone(entry.value()));
        match handle {
            None => {
                warn!(
                    "There is no cached data in localfile store for [{:?}]",
                    &uid
                );
                Ok(ResponseData::Local(PartitionedLocalData {
                    data: Default::default(),
                }))
            }
            Some(handle) => {
                let local_disk = &self.local_disks[handle.disk_index];
                if local_disk.is_corrupted()? {
                    return Err(WorkerError::LOCAL_DISK_OWNED_BY_PARTITION_CORRUPTED(
                        local_disk.root(),
                    ));
                }

                let file = handle.files.get_readable_file(ctx.storage_id)?;
                let data_len = file.file_stats().get_data_len();
                if offset + len > data_len {
                    return Err(anyhow!(
                        "Read offset {offset} length {len} exceeds file {} size {data_len} for {uid}",
                        ctx.storage_id
                    ).into());
                }
                let data_file_path = file.to_paths()?.data_path;

                let mut read_options = ReadOptions::default()
                    .with_read_range(ReadRange::RANGE(offset, len))
                    .with_task_id(ctx.task_id);

                // determine to use which io_mode. having the following limitations
                // 1. io_mode==DIRECT_IO, this is only valid when append use the direct_io mode!
                // 2. sendfile + splice are only valid with the tokio urpc transport
                let io_mode = if matches!(io_mode, IoMode::DIRECT_IO) {
                    if !self.direct_io_append_enable {
                        debug!("Fallback DIRECT_IO to BUFFER_IO due to append mode mismatch");
                        IoMode::BUFFER_IO
                    } else {
                        io_mode
                    }
                } else {
                    if matches!(rpc_source, RpcType::URPC(UrpcNetEngine::TOKIO)) {
                        io_mode
                    } else {
                        // todo: support sendfile/splice for urpc uring mechanism
                        io_mode.fallback(vec![IoMode::SPLICE, IoMode::SENDFILE], IoMode::BUFFER_IO)
                    }
                };
                read_options = read_options.with_io_mode(io_mode);

                if ctx.read_ahead_client_enabled {
                    let ahead = AheadOptions {
                        sequential: ctx.sequential,
                        read_batch_number: ctx.read_ahead_batch_number,
                        read_batch_size: ctx.read_ahead_batch_size,
                        next_read_segments: ctx.localfile_next_read_segments,
                    };
                    read_options = read_options.with_ahead_options(ahead);
                }

                let future_read = local_disk.read(&data_file_path, read_options);
                let data = future_read
                    .instrument_await(format!(
                        "getting data from offset:{} with expected {} bytes from localfile: {}",
                        offset, len, &data_file_path
                    ))
                    .await?;

                RPC_BATCH_DATA_BYTES_HISTOGRAM
                    .with_label_values(
                        &[&RPC_BATCH_BYTES_OPERATION::LOCALFILE_GET_DATA.to_string()],
                    )
                    .observe(data.len() as f64);

                Self::access_observe(data.len(), timer.elapsed().as_secs_f64());

                Ok(ResponseData::Local(PartitionedLocalData { data }))
            }
        }
    }

    async fn get_index(
        &self,
        ctx: ReadingIndexViewContext,
    ) -> Result<ResponseDataIndex, WorkerError> {
        let Some(handle) = self
            .partition_handles
            .get(&ctx.partition_id)
            .map(|entry| Arc::clone(entry.value()))
        else {
            return Ok(Local(LocalDataIndex::default()));
        };
        let disk = &self.local_disks[handle.disk_index];
        if disk.is_corrupted()? {
            return Err(WorkerError::LOCAL_DISK_OWNED_BY_PARTITION_CORRUPTED(
                disk.root(),
            ));
        }

        let files = handle.files.get_readable_files()?;
        let mut storage_ids = Vec::with_capacity(files.len());
        let mut indexes = Vec::with_capacity(files.len());
        let mut data_file_len = 0;
        let mut index_bytes = 0;
        for file in files {
            let paths = file.to_paths()?;
            let stats = file.file_stats();
            let data_len = stats.get_data_len();
            let index_len = stats.get_index_len();
            let options = ReadOptions::default()
                .with_read_range(ReadRange::RANGE(0, index_len))
                .with_io_mode(IoMode::BUFFER_IO);
            let data = disk
                .read(&paths.index_path, options)
                .instrument_await(format!(
                    "reading index data from file: {}",
                    paths.index_path
                ))
                .await?
                .freeze();
            if data.len() as u64 != index_len {
                return Err(anyhow!("Incomplete local index {}", paths.index_path).into());
            }
            if self.conf.index_consistency_detection_enable && data.len() >= INDEX_BLOCK_SIZE {
                if let Err(e) = Self::detect_index_inconsistency(
                    &data,
                    data_len as i64,
                    &disk.root(),
                    &paths.index_path,
                    &paths.data_path,
                ) {
                    error!("Errors on detecting index inconsistency. err: {}", e);
                }
            }

            // Keep offsets relative to each file and IDs in the same order as the index bytes.
            storage_ids.push(file.storage_id());
            data_file_len += data_len as i64;
            index_bytes += data.len();
            indexes.push(data);
        }
        RPC_BATCH_DATA_BYTES_HISTOGRAM
            .with_label_values(&[&RPC_BATCH_BYTES_OPERATION::LOCALFILE_GET_INDEX.to_string()])
            .observe(index_bytes as f64);
        let index_data = match indexes.len() {
            0 => DataBytes::default(),
            1 => DataBytes::Direct(indexes.pop().unwrap()),
            _ => DataBytes::Composed(ComposedBytes::from(indexes, index_bytes)),
        };
        Ok(Local(LocalDataIndex {
            index_data,
            data_file_len,
            storage_ids,
        }))
    }

    async fn purge(&self, ctx: &PurgeDataContext) -> Result<()> {
        let (app_id, shuffle_id_option) = ctx.extract();
        let raw_app_id = app_id.to_string();
        let data_relative_dir_path = match shuffle_id_option {
            Some(shuffle_id) => {
                LocalFileStore::gen_relative_path_for_shuffle(&raw_app_id, shuffle_id)
            }
            _ => LocalFileStore::gen_relative_path_for_app(&raw_app_id),
        };

        for local_disk_ref in self.local_disks.iter() {
            let disk = local_disk_ref.clone();
            disk.delete(&data_relative_dir_path).await?;
        }

        let keys_to_delete: Vec<_> = self
            .partition_handles
            .iter()
            .filter(|entry| {
                let uid = entry.key();
                uid.app_id == app_id && shuffle_id_option.is_none_or(|id| uid.shuffle_id == id)
            })
            .map(|entry| entry.key().clone())
            .collect();

        for key in keys_to_delete {
            if let Some((_, handle)) = self.partition_handles.remove(&key) {
                let _lock = handle.write_lock.lock().await;
                let size = handle.files.total_size();
                ctx.app_stats.dec_localfile(size);
                GAUGE_LOCAL_DISK_SERVICE_USED
                    .with_label_values(&[&self.local_disks[handle.disk_index].root()])
                    .sub(size as i64);
            }
        }

        Ok(())
    }

    async fn check_health(&self) -> Result<bool> {
        self.healthy_check()
    }

    async fn acquire_ticket(
        &self,
        _ctx: AcquireTicketContext,
    ) -> Result<RequireBufferResponse, WorkerError> {
        todo!()
    }

    async fn release_ticket(&self, _ctx: ReleaseTicketContext) -> Result<i64, WorkerError> {
        todo!()
    }

    fn register_app(&self, _ctx: RegisterAppContext) -> Result<()> {
        Ok(())
    }

    async fn storage_type(&self) -> StorageType {
        StorageType::LOCALFILE
    }
}

#[cfg(test)]
mod test {
    use std::path::Path;
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
    use std::sync::Arc;
    use std::time::Duration;

    use crate::app_manager::request_context::{
        PurgeDataContext, ReadingIndexViewContext, ReadingOptions, ReadingViewContext, RpcType,
        WritingData, WritingViewContext,
    };
    use crate::store::localfile::LocalFileStore;

    use crate::app_manager::app_stats::AppStats;
    use crate::app_manager::application_identifier::ApplicationId;
    use crate::app_manager::partition_identifier::PartitionUId;
    use crate::app_manager::purge_event::PurgeReason;
    use crate::app_manager::test::mock_writing_context;
    use crate::config::{FileSpillOptions, LocalfileStoreConfig, StorageType, UrpcNetEngine};
    use crate::error::WorkerError;
    use crate::metric::{
        GAUGE_LOCALFILE_SPILL_PARTITION_LOCK_WAITING_NUMBER, GAUGE_LOCAL_DISK_SERVICE_USED,
    };
    use crate::runtime::manager::RuntimeManager;
    use crate::store::index_codec::{IndexBlock, IndexCodec, INDEX_BLOCK_SIZE};
    use crate::store::local::partition_file_spill::{FileSpillManager, LocalSpillHandler};
    use crate::store::local::read_options::IoMode;
    use crate::store::local::LocalDiskStorage;
    use crate::store::mem::buffer::MemBlockBatch;
    use crate::store::spill::spill_test::mock::MockStore;
    use crate::store::spill::spill_test::tests::local_spill_runtime;
    use crate::store::{Block, DataBytes, ResponseData, ResponseDataIndex, Store};
    use bytes::{Buf, Bytes, BytesMut};
    use bytesize::ByteSize;
    use log::{error, info};

    #[test]
    fn insert_preserves_owned_order_and_sorts_shared_batches() -> anyhow::Result<()> {
        let temp_dir = tempfile::tempdir()?;
        let store = LocalFileStore::new(vec![temp_dir.path().display().to_string()]);
        let runtime = store.runtime_manager.clone();
        let uid = PartitionUId::new(&Default::default(), 0, 0);
        let block = |block_id, task_attempt_id| Block {
            block_id,
            task_attempt_id,
            length: 1,
            uncompress_length: 1,
            crc: 0,
            data: Bytes::from(vec![block_id as u8]),
        };

        runtime.wait(store.insert(WritingViewContext::new(
            uid.clone(),
            vec![block(9, 3), block(8, 1)],
            Default::default(),
        )))?;

        let batches = Arc::new(MemBlockBatch(vec![
            vec![block(3, 2), block(1, 1)],
            vec![block(2, 1)],
        ]));
        let ctx = WritingViewContext {
            app_stats: Default::default(),
            uid: uid.clone(),
            data_blocks: WritingData::Shared(batches.clone()),
            data_size: 3,
        };
        let cloned_ctx = ctx.clone();
        let WritingData::Shared(cloned_batches) = &cloned_ctx.data_blocks else {
            panic!("expected shared batches");
        };
        assert!(Arc::ptr_eq(&batches, cloned_batches));
        runtime.wait(store.insert(cloned_ctx))?;
        assert_eq!(3, batches[0][0].block_id);

        let ResponseDataIndex::Local(index) =
            runtime.wait(store.get_index(ReadingIndexViewContext {
                partition_id: uid.clone(),
            }))?;
        assert_eq!(5, index.data_file_len);
        assert_eq!(index.storage_ids, [0]);
        let mut index_bytes = index.index_data.freeze();
        assert_eq!(5 * INDEX_BLOCK_SIZE, index_bytes.len());
        for (offset, (block_id, task_id)) in [(9, 3), (8, 1), (1, 1), (2, 1), (3, 2)]
            .into_iter()
            .enumerate()
        {
            let entry = IndexCodec::decode(index_bytes.split_to(INDEX_BLOCK_SIZE))?;
            assert_eq!(block_id, entry.block_id);
            assert_eq!(task_id, entry.task_attempt_id);
            assert_eq!(offset as i64, entry.offset);
            assert_eq!(1, entry.length);
        }
        let data = runtime
            .wait(store.get_data(ReadingViewContext::new(
                uid,
                ReadingOptions::FILE_OFFSET_AND_LEN(0, 5),
                RpcType::GRPC,
            )))?
            .from_local();
        assert_eq!(&[9, 8, 1, 2, 3], data.freeze().as_ref());
        Ok(())
    }

    fn create_writing_ctx() -> WritingViewContext {
        let uid = PartitionUId::new(&Default::default(), 0, 0);
        let data = b"hello world!hello china!";
        let size = data.len();
        let writing_ctx = WritingViewContext::create_for_test(
            uid.clone(),
            vec![
                Block {
                    block_id: 0,
                    length: size as i32,
                    uncompress_length: 200,
                    crc: 0,
                    data: Bytes::copy_from_slice(data),
                    task_attempt_id: 0,
                },
                Block {
                    block_id: 1,
                    length: size as i32,
                    uncompress_length: 200,
                    crc: 0,
                    data: Bytes::copy_from_slice(data),
                    task_attempt_id: 0,
                },
            ],
            Default::default(),
        );

        writing_ctx
    }

    #[test]
    fn uring_urpc_disables_sendfile() -> anyhow::Result<()> {
        let temp_dir = tempfile::tempdir()?;
        let local_store = LocalFileStore::new(vec![temp_dir.path().display().to_string()]);
        let runtime = local_store.runtime_manager.clone();
        let writing_ctx = create_writing_ctx();
        let uid = writing_ctx.uid.clone();
        let data_size = writing_ctx.data_size as i64;

        runtime.wait(local_store.insert(writing_ctx))?;
        let reading_ctx = ReadingViewContext::new(
            uid,
            ReadingOptions::FILE_OFFSET_AND_LEN(0, data_size),
            RpcType::URPC(UrpcNetEngine::URING),
        )
        .with_io_mode(IoMode::SENDFILE);

        let data = runtime
            .wait(local_store.get_data(reading_ctx))?
            .from_local();
        assert!(matches!(data, DataBytes::Direct(_)));
        Ok(())
    }

    #[test]
    fn local_disk_under_exception_test() -> anyhow::Result<()> {
        let temp_dir = tempfile::tempdir().unwrap();
        let temp_path = temp_dir.path().to_str().unwrap().to_string();
        println!("init local file path: {}", &temp_path);
        let local_store = LocalFileStore::new(vec![temp_path.to_string()]);

        let runtime = local_store.runtime_manager.clone();

        let writing_view_ctx = create_writing_ctx();
        let insert_result = runtime.wait(local_store.insert(writing_view_ctx));

        if insert_result.is_err() {
            println!("{:?}", insert_result.err());
            panic!()
        }

        // case1: mark the local disk unhealthy, that will the following flush throw exception directly.
        let local_disk = local_store.local_disks[0].clone();
        local_disk.mark_operation_abnormal();

        let writing_view_ctx = create_writing_ctx();
        let insert_result = runtime.wait(local_store.insert(writing_view_ctx));
        match insert_result {
            Err(WorkerError::LOCAL_DISK_UNHEALTHY(_)) => {}
            _ => panic!(),
        }

        // case2: mark the local disk healthy, all things work!
        local_disk.mark_operation_normal();
        let writing_view_ctx = create_writing_ctx();
        let insert_result = runtime.wait(local_store.insert(writing_view_ctx));
        match insert_result {
            Err(WorkerError::LOCAL_DISK_UNHEALTHY(_)) => panic!(),
            _ => {}
        }

        // case3: mark the local disk corrupted, fail directly.
        local_disk.mark_corrupted();
        let writing_view_ctx = create_writing_ctx();
        let insert_result = runtime.wait(local_store.insert(writing_view_ctx));
        match insert_result {
            Err(WorkerError::PARTIAL_DATA_LOST(_)) => {}
            _ => panic!(),
        }

        Ok(())
    }

    fn create_writing_ctx_by_uid(uid: &PartitionUId) -> WritingViewContext {
        let data = b"hello world!hello china!";
        let size = data.len();
        let writing_ctx = WritingViewContext::create_for_test(
            uid.clone(),
            vec![
                Block {
                    block_id: 0,
                    length: size as i32,
                    uncompress_length: 200,
                    crc: 0,
                    data: Bytes::copy_from_slice(data),
                    task_attempt_id: 0,
                },
                Block {
                    block_id: 1,
                    length: size as i32,
                    uncompress_length: 200,
                    crc: 0,
                    data: Bytes::copy_from_slice(data),
                    task_attempt_id: 0,
                },
            ],
            Default::default(),
        );
        writing_ctx
    }

    #[test]
    fn multi_partitions_read() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let mut config = LocalfileStoreConfig::new(vec![dir.path().display().to_string()]);
        config.single_partition_file_size_threshold = Some(ByteSize::b(1));
        config.write_concurrency_per_disk = 1;
        config.direct_io_append_enable = true;
        let store = LocalFileStore::from(config, RuntimeManager::default());
        let app = ApplicationId::from("rotate");
        let uid = PartitionUId::new(&app, 3, 7);
        let stats = AppStats::default();
        let write = |id, data: &'static [u8]| {
            store.insert(WritingViewContext::new(
                uid.clone(),
                vec![Block {
                    block_id: id,
                    length: data.len() as i32,
                    uncompress_length: data.len() as i32,
                    crc: 0,
                    data: Bytes::from_static(data),
                    task_attempt_id: 0,
                }],
                stats.clone(),
            ))
        };
        let index = || {
            store.get_index(ReadingIndexViewContext {
                partition_id: uid.clone(),
            })
        };
        let read = |id, offset, len| {
            store.get_data(
                ReadingViewContext::new(
                    uid.clone(),
                    ReadingOptions::FILE_OFFSET_AND_LEN(offset, len),
                    RpcType::GRPC,
                )
                .with_storage_id(id),
            )
        };
        store.runtime_manager.wait(async {
            write(1, b"abc").await?;
            // Hold the next append after file selection but before either write.
            let permit = store.local_disks[0].acquire_write_permit().await?;
            let mut second = write(2, b"defg");
            assert!(futures::poll!(second.as_mut()).is_pending());
            let ResponseDataIndex::Local(first) = index().await?;
            assert_eq!(first.storage_ids, [0]);
            assert_eq!(first.data_file_len, 3);
            assert_eq!(read(0, 1, 2).await?.from_local().freeze(), &b"bc"[..]);
            assert!(read(1, 0, 1).await.is_err());
            assert!(read(0, 2, 2).await.is_err()); // Direct I/O padding is not data.
            drop(permit);
            second.await?;

            let ResponseDataIndex::Local(both) = index().await?;
            assert_eq!(both.storage_ids, [0, 1]);
            assert_eq!(both.data_file_len, 7);
            let mut bytes = both.index_data.freeze();
            for id in [1, 2] {
                let entry = IndexCodec::decode(bytes.split_to(INDEX_BLOCK_SIZE))?;
                assert_eq!((entry.block_id, entry.offset), (id, 0));
            }
            assert_eq!(read(1, 1, 3).await?.from_local().freeze(), &b"efg"[..]);
            assert_eq!(stats.snapshot().localfile_bytes, 7);
            store
                .purge(&PurgeDataContext::new(
                    &PurgeReason::SHUFFLE_LEVEL_EXPLICIT_UNREGISTER(app.clone(), 3),
                    stats.clone(),
                ))
                .await?;
            assert!(!dir.path().join("rotate/3").exists());
            assert_eq!(stats.snapshot().localfile_bytes, 0);
            let ResponseDataIndex::Local(empty) = index().await?;
            assert!(empty.storage_ids.is_empty());
            Ok(())
        })
    }

    struct AsyncSpillTest {
        dir: tempfile::TempDir,
        store: LocalFileStore,
        uid: PartitionUId,
        stats: AppStats,
        remote: Arc<MockStore>,
    }

    impl AsyncSpillTest {
        fn new(app_id: &str, remote: MockStore) -> anyhow::Result<Self> {
            let options = FileSpillOptions {
                max_concurrency: 1,
                max_attempts: 3,
                retry_interval_ms: 10,
                ..Default::default()
            };
            Self::with_options(app_id, remote, options)
        }

        fn with_options(
            app_id: &str,
            remote: MockStore,
            options: FileSpillOptions,
        ) -> anyhow::Result<Self> {
            let runtime = local_spill_runtime();
            let app_id = ApplicationId::from(app_id);
            let uid = PartitionUId::new(&app_id, 3, 7);
            let stats = AppStats::default();

            let dir = tempfile::tempdir()?;
            let mut config = LocalfileStoreConfig::new(vec![dir.path().display().to_string()]);
            config.single_partition_file_size_threshold = Some(ByteSize::b(4));
            config.async_spill = Some(options);
            let remote = Arc::new(remote);
            let store = LocalFileStore::from(config, runtime.clone());
            let app_stats = stats.clone();
            let handler = Arc::new(LocalSpillHandler::new(
                remote.clone(),
                Box::new(move |id| (id == &app_id).then(|| app_stats.clone())),
            ));
            store.set_spill_manager(FileSpillManager::new(
                &runtime,
                store.spill_options().unwrap(),
                handler,
            )?)?;
            Ok(Self {
                dir,
                store,
                uid,
                stats,
                remote,
            })
        }

        async fn write(&self, block_id: i64, data: &'static [u8]) -> anyhow::Result<()> {
            let block = Block {
                block_id,
                length: data.len() as i32,
                uncompress_length: data.len() as i32,
                crc: crc32fast::hash(data) as i64,
                data: Bytes::from_static(data),
                task_attempt_id: 0,
            };
            let ctx = WritingViewContext::new(self.uid.clone(), vec![block], self.stats.clone());
            tokio::time::timeout(Duration::from_secs(5), self.store.insert(ctx)).await??;
            Ok(())
        }

        async fn assert_local(&self, expected: &[(i32, &[u8])]) -> anyhow::Result<()> {
            let ResponseDataIndex::Local(index) = self
                .store
                .get_index(ReadingIndexViewContext {
                    partition_id: self.uid.clone(),
                })
                .await?;
            let ids: Vec<_> = expected.iter().map(|(id, _)| *id).collect();
            let size: usize = expected.iter().map(|(_, data)| data.len()).sum();
            assert_eq!(index.storage_ids, ids);
            assert_eq!(index.data_file_len, size as i64);
            assert_eq!(self.stats.snapshot().localfile_bytes, size as u64);
            let used = GAUGE_LOCAL_DISK_SERVICE_USED
                .with_label_values(&[&self.store.local_disks[0].root()]);
            assert_eq!(used.get(), size as i64);

            let path = self.dir.path().join(format!(
                "{}/{}/partition-{}",
                self.uid.app_id, self.uid.shuffle_id, self.uid.partition_id
            ));
            for id in 0..=1 {
                for ext in ["data", "index"] {
                    let file = path.join(format!("{id}.{ext}"));
                    assert_eq!(file.try_exists()?, ids.contains(&id), "{}", file.display());
                }
            }
            for &(id, data) in expected {
                let ctx = ReadingViewContext::new(
                    self.uid.clone(),
                    ReadingOptions::FILE_OFFSET_AND_LEN(0, data.len() as i64),
                    RpcType::GRPC,
                )
                .with_storage_id(id);
                assert_eq!(self.store.get_data(ctx).await?.from_local().freeze(), data);
            }
            Ok(())
        }

        async fn shutdown(&mut self) -> anyhow::Result<()> {
            // Closing the sender drains queued files. The worker releases the remote
            // store only after its last on_complete has returned.
            drop(self.store.spill_manager.take());
            wait_for_spill(|| Arc::strong_count(&self.remote) == 1).await
        }

        async fn purge(&self) -> anyhow::Result<()> {
            let reason = PurgeReason::APP_LEVEL_EXPLICIT_UNREGISTER(self.uid.app_id.clone());
            self.store
                .purge(&PurgeDataContext::new(&reason, self.stats.clone()))
                .await?;
            self.assert_local(&[]).await
        }
    }

    async fn wait_for_spill(done: impl Fn() -> bool) -> anyhow::Result<()> {
        tokio::time::timeout(Duration::from_secs(5), async {
            while !done() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await?;
        Ok(())
    }

    #[test]
    fn async_spill_test() -> anyhow::Result<()> {
        let blocked = Arc::new(AtomicBool::new(true));
        let remote = MockStore::new(
            StorageType::HDFS,
            &Arc::new(AtomicBool::new(true)),
            None,
            Some(blocked.clone()),
        );
        let mut test = AsyncSpillTest::new("async-spill", remote)?;
        let runtime = test.store.runtime_manager.clone();
        runtime.wait(async {
            test.write(1, b"aa").await?;
            test.assert_local(&[(0, b"aa")]).await?;
            assert_eq!(test.remote.inner.insert_ops.load(SeqCst), 0);

            test.write(2, b"bb").await?;
            wait_for_spill(|| test.remote.inner.insert_ops.load(SeqCst) > 0).await?;
            test.assert_local(&[(0, b"aabb")]).await?;
            test.write(3, b"cc").await?;
            test.assert_local(&[(0, b"aabb"), (1, b"cc")]).await?;

            blocked.store(false, SeqCst);
            test.shutdown().await?;
            assert_eq!(test.remote.inner.insert_ops.load(SeqCst), 1);
            test.assert_local(&[(1, b"cc")]).await?;
            test.purge().await
        })
    }

    #[test]
    fn disk_pressure_spills_largest_partition_first() -> anyhow::Result<()> {
        let blocked = Arc::new(AtomicBool::new(true));
        let remote = MockStore::new(
            StorageType::HDFS,
            &Arc::new(AtomicBool::new(true)),
            None,
            Some(blocked.clone()),
        );
        let options = FileSpillOptions {
            spill_on_file_size: false,
            spill_on_disk_pressure: true,
            disk_spill_high_watermark_ratio: Some(0.75),
            disk_spill_low_watermark_ratio: Some(0.65),
            ..Default::default()
        };
        let mut test = AsyncSpillTest::with_options("disk-pressure", remote, options)?;
        let disk = test.store.local_disks[0].clone();
        let available = Arc::new(AtomicU64::new(25));
        disk.with_capacity(Arc::new(AtomicU64::new(100)));
        disk.with_available(available.clone());

        let runtime = test.store.runtime_manager.clone();
        runtime.wait(async {
            test.write(1, b"abc").await?;
            let large = mock_writing_context(
                &test.uid.app_id,
                test.uid.shuffle_id,
                test.uid.partition_id + 1,
                1,
                12,
                test.stats.clone(),
            );
            let large_uid = large.uid.clone();
            test.store.insert(large).await?;
            let file = test
                .store
                .partition_handles
                .get(&large_uid)
                .unwrap()
                .files
                .get_readable_file(0)?;
            assert!(file.is_active());
            assert_eq!(disk.bytes_to_reclaim()?, 0);

            // At 76 bytes used, the 12-byte file alone takes usage below 65.
            available.store(24, SeqCst);
            wait_for_spill(|| test.remote.inner.insert_ops.load(SeqCst) > 0).await?;
            assert_eq!(disk.bytes_to_reclaim()?, 0);
            assert_eq!(test.stats.snapshot().localfile_bytes, 15);

            // Let usage recover before the upload releases its reservation.
            available.store(36, SeqCst);
            blocked.store(false, SeqCst);
            test.shutdown().await?;
            assert_eq!(test.remote.inner.insert_ops.load(SeqCst), 1);
            assert!(file.is_uploaded());
            test.assert_local(&[(0, b"abc")]).await?;

            available.store(24, SeqCst);
            assert_eq!(disk.bytes_to_reclaim()?, 12);
            available.store(27, SeqCst);
            assert_eq!(disk.bytes_to_reclaim()?, 0);
            test.purge().await
        })
    }

    #[test]
    fn async_spill_failed_test() -> anyhow::Result<()> {
        let remote = MockStore::new(
            StorageType::HDFS,
            &Arc::new(AtomicBool::new(true)),
            Some(Arc::new(AtomicBool::new(true))),
            None,
        );
        let mut test = AsyncSpillTest::new("async-spill-failed", remote)?;
        let runtime = test.store.runtime_manager.clone();
        runtime.wait(async {
            test.write(1, b"aabb").await?;
            wait_for_spill(|| test.remote.inner.insert_fail_ops.load(SeqCst) >= 3).await?;
            test.assert_local(&[(0, b"aabb")]).await?;
            test.write(2, b"cc").await?;
            test.shutdown().await?;
            assert_eq!(test.remote.inner.insert_ops.load(SeqCst), 3);
            assert_eq!(test.remote.inner.insert_fail_ops.load(SeqCst), 3);
            test.assert_local(&[(0, b"aabb"), (1, b"cc")]).await?;
            let failed = test
                .store
                .partition_handles
                .get(&test.uid)
                .unwrap()
                .files
                .get_readable_file(0)?;
            assert!(
                !failed.mark_upload(),
                "Exhausted file was eligible for another upload"
            );
            assert!(
                !failed.complete_upload(false),
                "Upload was still in progress"
            );
            test.purge().await
        })
    }

    #[test]
    fn purge_test() -> anyhow::Result<()> {
        let temp_dir = tempfile::tempdir().unwrap();
        let temp_path = temp_dir.path().to_str().unwrap().to_string();
        println!("init local file path: {}", &temp_path);
        let local_store = LocalFileStore::new(vec![temp_path.clone()]);

        let runtime = local_store.runtime_manager.clone();
        let app_stats = AppStats::default();
        let shuffle_size = b"hello world!hello china!".len() as u64 * 2;

        let app_id = "application_1747379850000_7237726_1749434628480";
        let application_id = ApplicationId::from(app_id);

        let shuffle_id_1 = 1;
        let shuffle_id_2 = 13;

        let uid_1 = PartitionUId::new(&application_id, shuffle_id_1, 0);
        let uid_2 = PartitionUId::new(&application_id, shuffle_id_2, 0);

        // for shuffle_id = 1
        let mut writing_ctx_1 = create_writing_ctx_by_uid(&uid_1);
        writing_ctx_1.app_stats = app_stats.clone();
        let insert_result = runtime.wait(local_store.insert(writing_ctx_1));
        if insert_result.is_err() {
            println!("{:?}", insert_result.err());
            panic!()
        }
        assert_eq!(
            true,
            runtime.wait(tokio::fs::try_exists(format!(
                "{}/{}/{}/partition-{}/0.data",
                &temp_path, &app_id, shuffle_id_1, "0"
            )))?
        );

        // for shuffle_id = 13
        let mut writing_ctx_2 = create_writing_ctx_by_uid(&uid_2);
        writing_ctx_2.app_stats = app_stats.clone();
        let insert_result = runtime.wait(local_store.insert(writing_ctx_2));
        if insert_result.is_err() {
            println!("{:?}", insert_result.err());
            panic!()
        }
        assert_eq!(
            true,
            runtime.wait(tokio::fs::try_exists(format!(
                "{}/{}/{}/partition-{}/0.data",
                &temp_path, &app_id, shuffle_id_2, "0"
            )))?
        );

        assert_eq!(shuffle_size * 2, app_stats.snapshot().localfile_bytes);

        // shuffle level purge
        runtime
            .wait(local_store.purge(&PurgeDataContext::new(
                &PurgeReason::SHUFFLE_LEVEL_EXPLICIT_UNREGISTER(
                    application_id.to_owned(),
                    shuffle_id_1,
                ),
                app_stats.clone(),
            )))
            .expect("");
        assert_eq!(shuffle_size, app_stats.snapshot().localfile_bytes);
        assert_eq!(
            false,
            runtime.wait(tokio::fs::try_exists(format!(
                "{}/{}/{}",
                &temp_path, &app_id, shuffle_id_1
            )))?
        );
        // the shuffle_id = 1 deletion will not effect shuffle_id = 13
        let reading_ctx = ReadingIndexViewContext {
            partition_id: uid_2.clone(),
        };
        match runtime.wait(local_store.get_index(reading_ctx)).expect("") {
            ResponseDataIndex::Local(index) => {
                assert!(index.data_file_len > 0);
            }
        }

        // app level purge
        let purge_ctx = PurgeDataContext {
            app_stats: app_stats.clone(),
            purge_reason: PurgeReason::APP_LEVEL_EXPLICIT_UNREGISTER(application_id.to_owned()),
        };
        runtime.wait(local_store.purge(&purge_ctx))?;
        runtime.wait(local_store.purge(&purge_ctx))?;
        assert_eq!(0, app_stats.snapshot().localfile_bytes);
        assert_eq!(
            false,
            runtime.wait(tokio::fs::try_exists(format!("{}/{}", &temp_path, &app_id)))?
        );

        Ok(())
    }

    #[test]
    #[ignore]
    fn local_store_test() {
        let temp_dir = tempfile::tempdir().unwrap();
        let temp_path = temp_dir.path().to_str().unwrap().to_string();
        info!("init local file path: {}", temp_path);
        let mut local_store = LocalFileStore::new(vec![temp_path]);

        let runtime = local_store.runtime_manager.clone();

        let uid = PartitionUId::new(&Default::default(), 0, 0);
        let data = b"hello world!hello china!";
        let size = data.len();
        let writing_ctx = WritingViewContext::create_for_test(
            uid.clone(),
            vec![
                Block {
                    block_id: 0,
                    length: size as i32,
                    uncompress_length: 200,
                    crc: 0,
                    data: Bytes::copy_from_slice(data),
                    task_attempt_id: 0,
                },
                Block {
                    block_id: 1,
                    length: size as i32,
                    uncompress_length: 200,
                    crc: 0,
                    data: Bytes::copy_from_slice(data),
                    task_attempt_id: 0,
                },
            ],
            Default::default(),
        );

        let insert_result = runtime.wait(local_store.insert(writing_ctx));
        if insert_result.is_err() {
            println!("{:?}", insert_result.err());
            panic!()
        }

        async fn get_and_check_partial_data(
            local_store: &mut LocalFileStore,
            uid: PartitionUId,
            size: i64,
            expected: &[u8],
        ) {
            let reading_ctx = ReadingViewContext::new(
                uid,
                ReadingOptions::FILE_OFFSET_AND_LEN(0, size as i64),
                RpcType::GRPC,
            );

            let read_result = local_store.get_data(reading_ctx).await;
            if read_result.is_err() {
                error!("failed to get the localfile data: {:?}", read_result.err());
                panic!()
            }

            match read_result.unwrap() {
                ResponseData::Local(partitioned_data) => {
                    assert_eq!(expected, partitioned_data.data.freeze().as_ref());
                }
                _ => panic!(),
            }
        }

        // case1: read the one partition block data
        runtime.wait(get_and_check_partial_data(
            &mut local_store,
            uid.clone(),
            size as i64,
            data,
        ));

        // case2: read the complete block data
        let mut expected = BytesMut::with_capacity(size * 2);
        expected.extend_from_slice(data);
        expected.extend_from_slice(data);
        runtime.wait(get_and_check_partial_data(
            &mut local_store,
            uid.clone(),
            size as i64 * 2,
            expected.freeze().as_ref(),
        ));

        // case3: get the index data
        let reading_index_view_ctx = ReadingIndexViewContext {
            partition_id: uid.clone(),
        };
        let result = runtime.wait(local_store.get_index(reading_index_view_ctx));
        if result.is_err() {
            panic!()
        }

        match result.unwrap() {
            ResponseDataIndex::Local(data) => {
                let mut index = data.index_data.freeze();
                let offset_1 = index.get_i64();
                assert_eq!(0, offset_1);
                let length_1 = index.get_i32();
                assert_eq!(size as i32, length_1);
                index.get_i32();
                index.get_i64();
                let block_id_1 = index.get_i64();
                assert_eq!(0, block_id_1);
                let task_id = index.get_i64();
                assert_eq!(0, task_id);

                let offset_2 = index.get_i64();
                assert_eq!(size as i64, offset_2);
                assert_eq!(size as i32, index.get_i32());
            }
        }

        temp_dir.close().unwrap();
    }

    #[test]
    fn data_insert_tracks_partition_lock_waiters() -> anyhow::Result<()> {
        use std::time::Duration;
        use tokio::time::timeout;

        let temp_dir = tempfile::tempdir()?;
        let temp_path = temp_dir.path().display().to_string();
        let local_store = LocalFileStore::new(vec![temp_path.clone()]);
        let runtime = local_store.runtime_manager.clone();
        let waiting =
            GAUGE_LOCALFILE_SPILL_PARTITION_LOCK_WAITING_NUMBER.with_label_values(&[&temp_path]);
        let ctx = create_writing_ctx();

        runtime.wait(async {
            local_store.insert(ctx.clone()).await?;
            assert_eq!(0, waiting.get());

            let handle = local_store
                .partition_handles
                .get(&ctx.uid)
                .unwrap()
                .value()
                .clone();
            let held_lock = handle.write_lock.lock().await;

            let mut pending_insert = Box::pin(local_store.insert(ctx.clone()));
            assert!(futures::poll!(pending_insert.as_mut()).is_pending());
            assert_eq!(1, waiting.get());

            let mut cancelled_insert = Box::pin(local_store.insert(ctx));
            assert!(futures::poll!(cancelled_insert.as_mut()).is_pending());
            assert_eq!(2, waiting.get());
            drop(cancelled_insert);
            assert_eq!(1, waiting.get());

            drop(held_lock);
            timeout(Duration::from_secs(1), pending_insert).await??;
            assert_eq!(0, waiting.get());

            Ok::<(), anyhow::Error>(())
        })?;

        Ok(())
    }

    #[test]
    fn data_insert_obeys_write_permit_and_rechecks_disk_health() -> anyhow::Result<()> {
        use std::time::Duration;
        use tokio::time::timeout;

        let temp_dir = tempfile::tempdir().unwrap();
        let temp_path = temp_dir.path().to_str().unwrap().to_string();
        let mut config = LocalfileStoreConfig::new(vec![temp_path]);
        config.write_concurrency_per_disk = 1;

        let local_store = LocalFileStore::from(config, RuntimeManager::default());
        let runtime = local_store.runtime_manager.clone();
        let local_disk = local_store.local_disks[0].clone();

        runtime.wait(async {
            let held_permit = local_disk.acquire_write_permit().await?;
            let first_insert = local_store.insert(create_writing_ctx());
            tokio::pin!(first_insert);

            assert!(
                timeout(Duration::from_millis(50), first_insert.as_mut())
                    .await
                    .is_err(),
                "data insert must wait when the data path has no write permit"
            );

            drop(held_permit);
            timeout(Duration::from_secs(1), first_insert.as_mut()).await??;

            let held_permit = local_disk.acquire_write_permit().await?;
            let second_insert = local_store.insert(create_writing_ctx());
            tokio::pin!(second_insert);

            assert!(
                timeout(Duration::from_millis(50), second_insert.as_mut())
                    .await
                    .is_err(),
                "the second insert must reach the write-permit wait"
            );

            local_disk.mark_operation_abnormal()?;
            drop(held_permit);

            let result = timeout(Duration::from_secs(1), second_insert.as_mut()).await?;
            assert!(matches!(result, Err(WorkerError::LOCAL_DISK_UNHEALTHY(_))));

            local_disk.mark_operation_normal()?;
            let released_permit =
                timeout(Duration::from_secs(1), local_disk.acquire_write_permit()).await??;
            drop(released_permit);

            Ok::<(), anyhow::Error>(())
        })?;

        Ok(())
    }

    #[test]
    fn direct_appends_are_immediately_visible_through_local_store() -> anyhow::Result<()> {
        let temp_dir = tempfile::tempdir().unwrap();
        let temp_path = temp_dir.path().to_str().unwrap().to_string();
        let mut config = LocalfileStoreConfig::new(vec![temp_path]);
        config.direct_io_append_enable = true;

        let local_store = LocalFileStore::from(config, RuntimeManager::default());
        let runtime = local_store.runtime_manager.clone();
        let uid = PartitionUId::new(&Default::default(), 0, 0);

        let first_data = vec![0x11; 3073];
        let second_data = vec![0x22; 2051];
        let first_block = Block {
            block_id: 101,
            length: first_data.len() as i32,
            uncompress_length: first_data.len() as i32,
            crc: 1001,
            data: Bytes::copy_from_slice(&first_data),
            task_attempt_id: 11,
        };
        let second_block = Block {
            block_id: 202,
            length: second_data.len() as i32,
            uncompress_length: second_data.len() as i32,
            crc: 2002,
            data: Bytes::copy_from_slice(&second_data),
            task_attempt_id: 22,
        };

        runtime.wait(local_store.insert(WritingViewContext::create_for_test(
            uid.clone(),
            vec![first_block],
            Default::default(),
        )))?;
        runtime.wait(local_store.insert(WritingViewContext::create_for_test(
            uid.clone(),
            vec![second_block],
            Default::default(),
        )))?;

        let ResponseDataIndex::Local(index) =
            runtime.wait(local_store.get_index(ReadingIndexViewContext {
                partition_id: uid.clone(),
            }))?;
        let expected_data_len = first_data.len() + second_data.len();
        assert_eq!(expected_data_len as i64, index.data_file_len);

        let mut index_bytes = index.index_data.freeze();
        assert_eq!(INDEX_BLOCK_SIZE * 2, index_bytes.len());
        let first_index = IndexCodec::decode(index_bytes.split_to(INDEX_BLOCK_SIZE))?;
        let second_index = IndexCodec::decode(index_bytes.split_to(INDEX_BLOCK_SIZE))?;
        assert_eq!(0, first_index.offset);
        assert_eq!(first_data.len() as i32, first_index.length);
        assert_eq!(101, first_index.block_id);
        assert_eq!(11, first_index.task_attempt_id);
        assert_eq!(first_data.len() as i64, second_index.offset);
        assert_eq!(second_data.len() as i32, second_index.length);
        assert_eq!(202, second_index.block_id);
        assert_eq!(22, second_index.task_attempt_id);

        let reading_ctx = ReadingViewContext::new(
            uid,
            ReadingOptions::FILE_OFFSET_AND_LEN(0, expected_data_len as i64),
            RpcType::GRPC,
        )
        .with_io_mode(IoMode::BUFFER_IO);
        let ResponseData::Local(partitioned_data) =
            runtime.wait(local_store.get_data(reading_ctx))?
        else {
            panic!("expected local data");
        };

        let mut expected = first_data;
        expected.extend_from_slice(&second_data);
        assert_eq!(expected.as_slice(), partitioned_data.data.freeze().as_ref());

        Ok(())
    }

    #[test]
    fn test_index_consistency() -> anyhow::Result<()> {
        let temp_dir = tempfile::tempdir().unwrap();
        let temp_path = temp_dir.path().to_str().unwrap().to_string();
        info!("init local file path: {}", temp_path);

        let mut raw_bytes = BytesMut::new();
        IndexCodec::encode(
            &IndexBlock {
                offset: 0,
                length: 10,
                uncompress_length: 0,
                crc: 0,
                block_id: 0,
                task_attempt_id: 0,
            },
            &mut raw_bytes,
        )?;
        let data_file_len = 10;

        let raw_bytes = raw_bytes.freeze();

        // case1: legal pass
        assert_eq!(
            true,
            LocalFileStore::detect_index_inconsistency(
                &raw_bytes,
                data_file_len,
                &"/".to_owned(),
                &"i.1".to_owned(),
                &"d.1".to_owned()
            )?
        );

        // case2: Illegal
        let data_file_len = 9;
        // create the index file in the dir of temp_path
        let index_file_path = "app-1/0/partition-1/0.index";
        let data_file_path = "app-1/0/partition-1/0.data";

        let abs_index_file_path = format!("{}/{}", &temp_path, index_file_path);
        let abs_data_file_path = format!("{}/{}", &temp_path, data_file_path);
        // create the empty file for the abs_index_file_path. empty file
        std::fs::create_dir_all(Path::new(&abs_index_file_path).parent().unwrap())?;
        std::fs::create_dir_all(Path::new(&abs_data_file_path).parent().unwrap())?;
        std::fs::write(&abs_index_file_path, &raw_bytes)?;
        std::fs::write(&abs_data_file_path, &raw_bytes)?;

        assert_eq!(
            false,
            LocalFileStore::detect_index_inconsistency(
                &raw_bytes,
                data_file_len,
                &temp_path,
                &index_file_path.to_owned(),
                &data_file_path.to_owned()
            )?
        );

        Ok(())
    }
}
