//! Assemble the two sources once per pass. Only Riffle probes can be requested later.
use std::sync::LazyLock;

use anyhow::Result;
use chrono::{DateTime, Utc};

use crate::{
    api::{ClusterMeta, DesiredCluster},
    clients::{ClusterResourceClient, RiffleAdminClient},
    executor::Executor,
    observed::{
        ObservationTime, Observations, kubernetes::WorkerRevision, riffle::RiffleClusterObservation,
    },
    observer::{KubernetesObserver, RiffleObserver},
    planner::{ClusterPlanner, Next, ReconcileProgress, ReconcileResult, RiffleProbe},
};

pub struct ClusterReconciler<'a> {
    meta: &'a ClusterMeta,
    kubernetes: KubernetesObserver<'a>,
    riffle: RiffleObserver<'a>,
    executor: Executor<'a>,
}

impl<'a> ClusterReconciler<'a> {
    pub fn new(kube: ClusterResourceClient<'a>, admin: &'a RiffleAdminClient) -> Self {
        Self {
            meta: kube.meta(),
            kubernetes: KubernetesObserver::new(kube),
            riffle: RiffleObserver::new(admin),
            executor: Executor::new(kube, admin),
        }
    }

    async fn observe(&self, desired: &DesiredCluster) -> Result<Observations> {
        static OPERATOR_EPOCH: LazyLock<DateTime<Utc>> = LazyLock::new(Utc::now);
        let count = desired.coordinator.replicas;
        let kubernetes = self.kubernetes.observe(count).await?;
        let riffle = if kubernetes.worker_revisions.is_empty() {
            RiffleClusterObservation::default()
        } else {
            let hosts = self.meta.coordinator_pod_hosts(count);
            self.riffle.observe(&hosts).await
        };
        Ok(Observations {
            kubernetes,
            riffle,
            time: ObservationTime {
                sampled_at: Utc::now(),
                operator_epoch: *OPERATOR_EPOCH,
            },
        })
    }

    pub async fn reconcile(
        &self,
        desired: &DesiredCluster,
        progress: &ReconcileProgress,
    ) -> Result<(ReconcileResult, Vec<WorkerRevision>)> {
        let mut observed = self.observe(desired).await?;
        loop {
            match ClusterPlanner::plan(desired, &observed, progress)? {
                Next::Observe(probe) => {
                    let sampling_details = matches!(probe, RiffleProbe::Details(_));
                    self.riffle.probe(&mut observed.riffle, probe).await;
                    if sampling_details {
                        observed.time.sampled_at = Utc::now();
                    }
                }
                Next::Execute(plan) => {
                    let execution = self.executor.execute(&plan).await;
                    let result = plan.finish(execution)?;
                    return Ok((result, observed.kubernetes.worker_revisions));
                }
            }
        }
    }
}
