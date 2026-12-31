//! Interpret an ordered plan. Only precondition checks may read live state here.
use anyhow::{Result, ensure};

use crate::{
    clients::{ClusterResourceClient, RiffleAdminClient},
    planner::{Action, Execution, ReconcilePlan},
};

pub struct Executor<'a> {
    kube: ClusterResourceClient<'a>,
    admin: &'a RiffleAdminClient,
}

impl<'a> Executor<'a> {
    pub fn new(kube: ClusterResourceClient<'a>, admin: &'a RiffleAdminClient) -> Self {
        Self { kube, admin }
    }

    pub async fn execute(&self, plan: &ReconcilePlan<'_>) -> Result<Execution> {
        let desired = plan.desired();
        for action in plan.actions() {
            match action {
                Action::EnsureSharedResources => self.kube.ensure_shared(desired).await?,
                Action::EnsureCoordinator {
                    replicas,
                    require_ready,
                } => {
                    ensure!(
                        *replicas == desired.coordinator.replicas,
                        "Coordinator target changed"
                    );
                    self.kube
                        .ensure_coordinator_set(desired, *require_ready)
                        .await?;
                }
                Action::CreateRevision { number, replicas } => {
                    ensure!(
                        *replicas == desired.worker.replicas,
                        "Worker target changed"
                    );
                    let revision = self.kube.ensure_revision(desired, *number, None).await?;
                    return Ok(Execution::Created(revision));
                }
                Action::ScaleUp { revision, from, to } => {
                    ensure!(
                        *from == revision.replicas && from < to && *to == desired.worker.replicas,
                        "invalid scale-up plan"
                    );
                    self.kube
                        .ensure_revision(desired, revision.number, Some(revision))
                        .await?;
                }
                Action::Maintain { revision } => {
                    ensure!(
                        revision.replicas == desired.worker.replicas,
                        "Worker size changed"
                    );
                    self.kube
                        .ensure_revision(desired, revision.number, Some(revision))
                        .await?;
                }
                Action::Update(updates) => {
                    if let Err(error) = self.admin.update_workers(updates).await {
                        return Ok(Execution::UpdateFailed(error));
                    }
                }
                Action::Wait => {}
                Action::Shrink {
                    target,
                    fleet,
                    replicas,
                    lowest_ordinal,
                    fingerprint,
                } => {
                    let current = self.kube.worker_pods(std::slice::from_ref(target)).await?;
                    ensure!(
                        current.for_scale_down(target, *replicas, *lowest_ordinal)? == **fleet,
                        "Worker identities changed during scale-down"
                    );
                    if let Err(error) = self.kube.shrink(target, *replicas, fingerprint).await {
                        return Ok(Execution::ShrinkUnconfirmed(error));
                    }
                }
                Action::Retire {
                    source,
                    target,
                    fleet,
                    reverting,
                    fingerprint,
                } => {
                    let current = self
                        .kube
                        .worker_pods(&[source.clone(), target.clone()])
                        .await?;
                    ensure!(
                        current.for_upgrade(source, target, *reverting)? == **fleet,
                        "Worker identities changed during upgrade"
                    );
                    self.kube.retire(source, target, fingerprint).await?;
                }
            }
        }
        Ok(Execution::Done)
    }
}
