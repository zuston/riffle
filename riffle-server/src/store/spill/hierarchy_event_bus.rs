use crate::config::StorageType::{HDFS, LOCALFILE};
use crate::config::{Config, SpillSchedulingPolicy, StorageType};
use crate::config_reconfigure::ReconfigurableConfManager;
use crate::config_ref::StaticConfRef;
use crate::ddashmap::DDashMap;
use crate::event_bus::queue::{EventQueue, FifoQueue, PartitionPriorityQueue};
use crate::event_bus::{Event, EventBus, Subscriber};
use crate::runtime::manager::RuntimeManager;
use crate::store::spill::SpillMessage;
use anyhow::Result;
use dashmap::DashMap;
use log::info;
use std::sync::Arc;
use tokio::sync::Semaphore;
// This is the predefined event bus for the spill operations.
// The parent is the dispatcher, it will firstly get the candidate
// storage, and then send these concrete storage event into the corresponding
// child storage specific eventbus.
//
// This is to isolate the localfile / hdfs writing for better performance to avoid
// slow down scheduling in the same runtime or concurrency limit.
//
//
//                                           +--------------------------+          +--------------+
//                                           |                          |          |              |
//                                  +-------->localfile flush event bus +----------> io scheduler |
//                                  |        |                          |          |              |
//                                  |        +--------------------------+          +-------+------+
// +-----------------------+        |                                                      |
// |                       |        |                                                      |
// | dispatcher event bus  +--------+                                                      |
// |                       |        |                                                      |
// +-----------------------+        |                                                      |
//                                  |        +--------------------------+       +----------v-------------+
//                                  |        |                          |       |                        |
//                                  +-------->  hdfs flush event bus    |       |     localfile flush    |
//                                           |                          |       |                        |
//                                           +-----------+--------------+       |   blocking thread pool |
//                                                       |                      |                        |
//                                                       |                      +------------------------+
//                                                       |
//                                                       |
//                                         +-------------v----------------+
//                                         |                              |
//                                         |          hdfs flush          |
//                                         |                              |
//                                         |      blocking thread pool    |
//                                         |                              |
//                                         +------------------------------+

pub(in crate::store) const MAX_CONCURRENCY: usize = 1000000;

fn localfile_spill_task_concurrency(config: &Config) -> usize {
    config.localfile_store.as_ref().map_or(1, |localfile| {
        localfile
            .data_paths
            .len()
            .saturating_mul(localfile.write_concurrency_per_disk)
            .clamp(1, MAX_CONCURRENCY)
    })
}

pub struct HierarchyEventBus<T> {
    parent: EventBus<T>,
    pub(crate) children: DDashMap<StorageType, EventBus<T>>,
}

impl HierarchyEventBus<SpillMessage> {
    pub fn new(
        runtime_manager: &RuntimeManager,
        config: &Config,
        reconf_manager: &ReconfigurableConfManager,
    ) -> Self {
        // This is only a task admission guard. The actual I/O concurrency is enforced
        // independently by each local disk.
        let localfile_concurrency =
            StaticConfRef::new(localfile_spill_task_concurrency(config)).into();
        // parent is just as a dispatcher, there is no need to do any concurrency limitation
        let parent: EventBus<SpillMessage> = EventBus::new(
            &runtime_manager.dispatch_runtime,
            "Hierarchy-Parent".to_string(),
            StaticConfRef::new(MAX_CONCURRENCY).into(),
        );

        // init the localfile flushing event bus with scheduling policy to reduce lock contention
        let scheduling_policy = config.hybrid_store.localfile_spill_scheduling_policy;
        info!("Localfile spill scheduling policy: {:?}", scheduling_policy);
        let queue: Arc<dyn EventQueue<SpillMessage>> = match scheduling_policy {
            SpillSchedulingPolicy::Fifo => Arc::new(FifoQueue::new()),
            SpillSchedulingPolicy::PartitionPriority => {
                Arc::new(PartitionPriorityQueue::new(|message: &SpillMessage| {
                    message.ctx.uid.clone()
                }))
            }
        };
        let child_localfile = EventBus::new_with_queue(
            &runtime_manager.localfile_write_runtime,
            "Hierarchy-Child-localfile".to_string(),
            localfile_concurrency,
            queue,
        );

        // HDFS and object storage share the remote I/O runtime.
        let object = config.object_store_config();
        let (remote_type, name, concurrency) = if let Some((backend, conf)) = object {
            let limit = conf.max_concurrency.clamp(1, MAX_CONCURRENCY);
            let name = if backend == StorageType::GCS {
                "Hierarchy-Child-gcs"
            } else {
                "Hierarchy-Child-s3"
            };
            (backend, name, StaticConfRef::new(limit).into())
        } else {
            let hdfs_concurrency = match config.hybrid_store.memory_spill_to_hdfs_concurrency {
                Some(_) => reconf_manager
                    .register("hybrid_store.memory_spill_to_hdfs_concurrency")
                    .unwrap(),
                _ => StaticConfRef::new(
                    runtime_manager
                        .remote_store_write_runtime
                        .max_blocking_threads_num(),
                )
                .into(),
            };
            (HDFS, "Hierarchy-Child-hdfs", hdfs_concurrency)
        };
        let child_remote = EventBus::new(
            &runtime_manager.remote_store_write_runtime,
            name.to_string(),
            concurrency,
        );

        let children = DDashMap::with_capacity(2);
        children.insert(LOCALFILE, child_localfile);
        children.insert(remote_type, child_remote);

        Self { parent, children }
    }

    pub fn subscribe<
        R: Subscriber<Input = SpillMessage> + 'static + Send + Sync + Clone,
        T: Subscriber<Input = SpillMessage> + 'static + Send + Sync + Clone,
    >(
        &self,
        storage_selection_handler: R,
        storage_flush_handler: T,
    ) {
        self.parent.subscribe(storage_selection_handler);
        for bus in self.children.iter() {
            bus.subscribe(storage_flush_handler.clone());
        }
    }

    pub async fn publish(&self, event: Event<SpillMessage>) -> Result<()> {
        self.parent.publish(event).await
    }
}

#[cfg(test)]
mod tests {
    use crate::app_manager::partition_identifier::PartitionUId;
    use crate::app_manager::request_context::{WritingData, WritingViewContext};
    use crate::config::StorageType::{HDFS, LOCALFILE};
    use crate::config::{Config, LocalfileStoreConfig, RuntimeConfig, SpillSchedulingPolicy};
    use crate::config_reconfigure::ReconfigurableConfManager;
    use crate::event_bus::{Event, Subscriber};
    use crate::runtime::manager::RuntimeManager;
    use crate::store::mem::buffer::MemoryBuffer;
    use crate::store::spill::hierarchy_event_bus::{HierarchyEventBus, MAX_CONCURRENCY};
    use crate::store::spill::SpillMessage;
    use anyhow::Result;
    use async_trait::async_trait;
    use std::sync::atomic::Ordering::SeqCst;
    use std::sync::atomic::{AtomicBool, AtomicU64};
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::sync::Semaphore;

    #[derive(Clone)]
    struct SelectionHandler {
        ops: Arc<AtomicU64>,
        result_ref: Arc<AtomicBool>,
        event_bus: Arc<HierarchyEventBus<SpillMessage>>,
    }
    #[async_trait]
    impl Subscriber for SelectionHandler {
        type Input = SpillMessage;

        async fn on_event(&self, event: Event<Self::Input>) -> bool {
            let msg = &event.data;
            msg.set_candidate_storage_type(LOCALFILE);
            self.ops.fetch_add(1, SeqCst);
            if self.result_ref.load(SeqCst) {
                let _ = self
                    .event_bus
                    .children
                    .get(&LOCALFILE)
                    .unwrap()
                    .publish(event)
                    .await;
            }
            true
        }
    }

    #[derive(Clone)]
    struct FlushHandler {
        ops: Arc<AtomicU64>,
        result_ref: Arc<AtomicBool>,
        failure_counter: Arc<AtomicU64>,
        failure_max: u64,
        event_bus: Arc<HierarchyEventBus<SpillMessage>>,
    }
    #[async_trait]
    impl Subscriber for FlushHandler {
        type Input = SpillMessage;

        async fn on_event(&self, event: Event<Self::Input>) -> bool {
            println!("Flushed");
            self.ops.fetch_add(1, SeqCst);
            if self.result_ref.load(SeqCst) {
                return true;
            }
            if self.failure_counter.load(SeqCst) < self.failure_max {
                let _ = self.event_bus.publish(event).await;
                self.failure_counter.fetch_add(1, SeqCst);
            }
            true
        }
    }

    #[test]
    fn test_localfile_scheduling_policy() -> Result<()> {
        struct BlockingHandler {
            started: async_channel::Sender<u64>,
            gate: Arc<Semaphore>,
        }

        #[async_trait]
        impl Subscriber for BlockingHandler {
            type Input = SpillMessage;

            async fn on_event(&self, event: Event<SpillMessage>) -> bool {
                self.started.send(event.data.flight_id).await.unwrap();
                self.gate.acquire().await.unwrap().forget();
                true
            }
        }

        let runtime_manager = RuntimeManager::from(RuntimeConfig {
            read_thread_num: 1,
            localfile_write_thread_num: 1,
            remote_store_thread_num: 1,
            http_thread_num: 1,
            default_thread_num: 1,
            dispatch_thread_num: 1,
            read_ahead_thread_number: 1,
        });
        for (policy, expected_second) in [
            (SpillSchedulingPolicy::Fifo, 1),
            (SpillSchedulingPolicy::PartitionPriority, 2),
        ] {
            let mut config = Config::create_simple_config();
            let mut localfile = LocalfileStoreConfig::new(vec!["/data1".to_string()]);
            localfile.write_concurrency_per_disk = 2;
            config.localfile_store = Some(localfile);
            config.hybrid_store.localfile_spill_scheduling_policy = policy;
            let reconf_manager = ReconfigurableConfManager::new(&config, None)?;
            let event_bus = HierarchyEventBus::new(&runtime_manager, &config, &reconf_manager);
            let bus = event_bus.children.get(&LOCALFILE).unwrap();
            let (started, received) = async_channel::unbounded();
            let gate = Arc::new(Semaphore::new(0));
            bus.subscribe(BlockingHandler {
                started,
                gate: gate.clone(),
            });
            let message = |partition_id, flight_id| SpillMessage {
                buffer: Arc::new(
                    crate::store::mem::buffer::configured_buffer::ConfiguredMemoryBuffer::new(
                        Default::default(),
                    ),
                ),
                ctx: WritingViewContext {
                    app_stats: Default::default(),
                    uid: PartitionUId {
                        partition_id,
                        ..Default::default()
                    },
                    data_blocks: WritingData::Shared(Arc::new(Default::default())),
                    data_size: 0,
                },
                app_is_exist_func: Arc::new(|_| true),
                retry_cnt: Default::default(),
                flight_id,
                candidate_store_type: Default::default(),
                huge_partition_tag: Default::default(),
            };

            runtime_manager.wait(async {
                bus.publish(message(0, 0).into()).await?;
                assert_eq!(
                    0,
                    tokio::time::timeout(Duration::from_secs(2), received.recv()).await??
                );
                bus.publish(message(0, 1).into()).await?;
                bus.publish(message(1, 2).into()).await?;
                assert_eq!(
                    expected_second,
                    tokio::time::timeout(Duration::from_secs(2), received.recv()).await??
                );
                assert!(received.try_recv().is_err());
                gate.add_permits(3);
                Ok::<_, anyhow::Error>(())
            })?;
        }
        Ok(())
    }

    #[test]
    fn test_concurrency() -> Result<()> {
        let runtime_manager = RuntimeManager::default();
        let config = Config::create_simple_config();
        let reconf_manager = ReconfigurableConfManager::new(&config, None).unwrap();
        let event_bus = HierarchyEventBus::new(&runtime_manager, &config, &reconf_manager);

        let localfile_bus = event_bus.children.get(&LOCALFILE).unwrap();
        let hdfs_bus = event_bus.children.get(&HDFS).unwrap();

        // A localfile child is always installed, even when local storage is disabled.
        assert_eq!(1, localfile_bus.concurrency_limit());
        assert_eq!(
            runtime_manager
                .remote_store_write_runtime
                .max_blocking_threads_num(),
            hdfs_bus.concurrency_limit()
        );
        assert_eq!(MAX_CONCURRENCY, event_bus.parent.concurrency_limit());

        // The localfile task limit is derived from the number of data paths and the
        // per-disk write limit. HDFS keeps its independent dynamic setting.
        let mut config = Config::create_simple_config();
        let mut localfile_config = crate::config::LocalfileStoreConfig::new(vec![
            "/data1/uniffle".to_string(),
            "/data2/uniffle".to_string(),
            "/data3/uniffle".to_string(),
        ]);
        localfile_config.write_concurrency_per_disk = 7;
        config.localfile_store = Some(localfile_config);
        config.hybrid_store.memory_spill_to_hdfs_concurrency = Some(20);
        let reconf_manager = ReconfigurableConfManager::new(&config, None).unwrap();
        let event_bus = HierarchyEventBus::new(&runtime_manager, &config, &reconf_manager);
        let localfile_bus = event_bus.children.get(&LOCALFILE).unwrap();
        let hdfs_bus = event_bus.children.get(&HDFS).unwrap();

        assert_eq!(21, localfile_bus.concurrency_limit());
        assert_eq!(20, hdfs_bus.concurrency_limit());
        assert_eq!(MAX_CONCURRENCY, event_bus.parent.concurrency_limit());

        Ok(())
    }

    #[test]
    fn test_event_bus() -> Result<()> {
        verify_event_bus(SpillSchedulingPolicy::Fifo)
    }

    #[test]
    fn test_partition_priority_event_bus() -> Result<()> {
        verify_event_bus(SpillSchedulingPolicy::PartitionPriority)
    }

    fn verify_event_bus(policy: SpillSchedulingPolicy) -> Result<()> {
        let runtime_manager = RuntimeManager::default();
        let mut config = Config::create_simple_config();
        config.localfile_store = Some(LocalfileStoreConfig::default());
        config.hybrid_store.localfile_spill_scheduling_policy = policy;
        let reconf_manager = ReconfigurableConfManager::new(&config, None).unwrap();
        let event_bus = Arc::new(HierarchyEventBus::new(
            &runtime_manager,
            &config,
            &reconf_manager,
        ));

        let select_handler_ops = Arc::new(AtomicU64::new(0));
        let select_handler_result = Arc::new(AtomicBool::new(true));

        let cloned = select_handler_ops.clone();
        let result_cloned = select_handler_result.clone();
        let select_handler = SelectionHandler {
            ops: cloned,
            result_ref: result_cloned,
            event_bus: event_bus.clone(),
        };

        let flush_handler_ops = Arc::new(AtomicU64::new(0));
        let flush_handler_result = Arc::new(AtomicBool::new(true));

        let cloned = flush_handler_ops.clone();
        let result_cloned = flush_handler_result.clone();
        let flush_handler = FlushHandler {
            ops: cloned,
            result_ref: result_cloned,
            failure_counter: Default::default(),
            failure_max: 3,
            event_bus: event_bus.clone(),
        };

        event_bus.subscribe(select_handler, flush_handler);

        let spill_msg = SpillMessage {
            buffer: Arc::new(
                crate::store::mem::buffer::configured_buffer::ConfiguredMemoryBuffer::new(
                    Default::default(),
                ),
            ),
            ctx: WritingViewContext {
                app_stats: Default::default(),
                uid: Default::default(),
                data_blocks: WritingData::Shared(Arc::new(Default::default())),
                data_size: 0,
            },
            app_is_exist_func: Arc::new(|_| true),
            retry_cnt: Default::default(),
            flight_id: 0,
            candidate_store_type: Arc::new(parking_lot::Mutex::new(None)),
            huge_partition_tag: Default::default(),
        };
        let f = event_bus.publish(spill_msg.clone().into());
        let _ = runtime_manager.wait(f);

        // case1
        awaitility::at_most(Duration::from_secs(1)).until(|| select_handler_ops.load(SeqCst) == 1);
        awaitility::at_most(Duration::from_secs(1)).until(|| flush_handler_ops.load(SeqCst) == 1);
        select_handler_ops.store(0, SeqCst);
        flush_handler_ops.store(0, SeqCst);

        // case2: the event will be drop by the parent event bus because it returns false.
        select_handler_result.store(false, SeqCst);
        let f = event_bus.publish(spill_msg.clone().into());
        let _ = runtime_manager.wait(f);
        awaitility::at_most(Duration::from_secs(1)).until(|| select_handler_ops.load(SeqCst) == 1);
        awaitility::at_most(Duration::from_secs(1)).until(|| flush_handler_ops.load(SeqCst) == 0);

        select_handler_ops.store(0, SeqCst);
        select_handler_result.store(true, SeqCst);

        // case3: the failure event in flush handler will be retry until it returns true
        flush_handler_result.store(false, SeqCst);
        let f = event_bus.publish(spill_msg.clone().into());
        let _ = runtime_manager.wait(f);

        awaitility::at_most(Duration::from_secs(1)).until(|| flush_handler_ops.load(SeqCst) == 4);
        assert_eq!(4, select_handler_ops.load(SeqCst));

        Ok(())
    }
}
