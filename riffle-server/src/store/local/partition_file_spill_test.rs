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

use crate::app_manager::app_stats::AppStats;
use crate::app_manager::application_identifier::ApplicationId;
use crate::app_manager::partition_identifier::PartitionUId;
use crate::app_manager::purge_event::PurgeReason;
use crate::app_manager::request_context::{
    PurgeDataContext, ReadingIndexViewContext, ReadingOptions, ReadingViewContext, RpcType,
    WritingViewContext,
};
use crate::app_manager::test::mock_writing_context;
use crate::config::{FileSpillOptions, LocalfileStoreConfig, StorageType};
use crate::metric::GAUGE_LOCAL_DISK_SERVICE_USED;
use crate::store::local::partition_file_spill::{FileSpillManager, LocalSpillHandler};
use crate::store::localfile::LocalFileStore;
use crate::store::spill::spill_test::mock::MockStore;
use crate::store::spill::spill_test::tests::local_spill_runtime;
use crate::store::{Block, ResponseDataIndex, Store};
use bytes::Bytes;
use bytesize::ByteSize;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::sync::Arc;
use std::time::Duration;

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
        let used =
            GAUGE_LOCAL_DISK_SERVICE_USED.with_label_values(&[&self.store.local_disks[0].root()]);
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
