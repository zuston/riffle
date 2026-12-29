//! Choose Worker commands and preserve operation progress across retries.
mod activation;
mod coordinator;
mod decommission;
mod inventory;
mod operation;
mod scale_down;
mod upgrade;

pub use activation::{WorkerCommand, WorkerUpdates};
pub(super) use coordinator::CoordinatorChecks;
use coordinator::OutgoingWorkers;
use decommission::{DecommissionProgress, Phase};
pub use inventory::WorkerGroups;
use inventory::{Fleet, PodReadiness};
pub use operation::WorkerOperation;
pub(crate) use scale_down::WorkerScaleDown;
pub(crate) use upgrade::WorkerUpgrade;

use anyhow::{Context, Result, ensure};

use crate::{
    api::WorkerSpec,
    observed::{
        ObservationTime,
        kubernetes::{KubernetesObservation, WorkerPods, WorkerRevision},
        riffle::RiffleClusterObservation,
    },
    planner::{Action, ClusterHealth, Execution, Reason, ReconcileProgress, ReconcileResult},
};

enum Progress {
    Activate(Fleet),
    ScaleDown(WorkerScaleDown),
    Upgrade {
        source: WorkerRevision,
        plan: WorkerUpgrade,
        serving: bool,
    },
}

pub struct WorkerPlanner<'a> {
    spec: &'a WorkerSpec,
    target: &'a WorkerRevision,
    pods: &'a WorkerPods,
    coordinators: CoordinatorChecks<'a>,
    time: ObservationTime,
    health: ClusterHealth,
    progress: Progress,
}

impl<'a> WorkerPlanner<'a> {
    pub fn new(
        spec: &'a WorkerSpec,
        target: &'a WorkerRevision,
        kubernetes: &'a KubernetesObservation,
        coordinators: CoordinatorChecks<'a>,
        time: ObservationTime,
        previous: &ReconcileProgress,
        operation: WorkerOperation<'_>,
    ) -> Result<Self> {
        let pods = &kubernetes.worker_pods;
        let (mut health, ready) =
            worker_health(pods.readiness(target), &coordinators, spec.replicas);
        health.ready_coordinators = kubernetes.coordinator.ready_replicas;
        let progress = match operation {
            WorkerOperation::Upgrade { source, .. } => {
                let plan =
                    WorkerUpgrade::plan(source, target, previous.upgrade.as_ref(), time.sampled_at);
                Progress::Upgrade {
                    source: source.clone(),
                    plan,
                    serving: false,
                }
            }
            WorkerOperation::ScaleDown { plan, .. } => Progress::ScaleDown(plan),
            WorkerOperation::Maintain { .. } | WorkerOperation::ScaleUp { .. } => {
                Progress::Activate(ready)
            }
            WorkerOperation::Start | WorkerOperation::BeginUpgrade { .. } => {
                anyhow::bail!("cannot activate Workers before observing the new revision")
            }
        };
        Ok(Self {
            spec,
            target,
            pods,
            coordinators,
            time,
            health,
            progress,
        })
    }

    pub fn prepare(&mut self) -> Result<Option<WorkerGroups>> {
        match &mut self.progress {
            Progress::Activate(ready) => Ok(Some(WorkerGroups {
                retained: std::mem::take(ready),
                ..Default::default()
            })),
            Progress::ScaleDown(plan) => {
                plan.prepare(self.spec, self.target, self.pods, self.time.sampled_at)
            }
            Progress::Upgrade {
                source,
                plan,
                serving,
            } => {
                let targets = plan.prepare(
                    self.spec,
                    self.target,
                    self.pods,
                    source,
                    self.time.sampled_at,
                )?;
                if let Some(fleet) = &targets {
                    // Registration gates activation. Availability gates decommissioning.
                    *serving = self
                        .coordinators
                        .new_workers_ready(fleet.retained.keys().copied())?;
                }
                Ok(targets)
            }
        }
    }

    pub fn after_activation(
        &mut self,
        fleet: &WorkerGroups,
        riffle: &RiffleClusterObservation,
    ) -> Result<Option<OutgoingWorkers>> {
        let active = fleet.retained_serving(riffle)?;
        let coordinators = &self.coordinators;
        let retained = fleet.retained.keys().copied();
        let progress = match &mut self.progress {
            Progress::Activate(_) => {
                if !active {
                    self.health
                        .update(Reason::WaitingForWorkers, "Activating ready Workers".into());
                }
                return Ok(None);
            }
            Progress::ScaleDown(plan) => {
                if !active || !coordinators.retained_workers_ready(retained)? {
                    let phase = if fleet.restoring.is_empty() {
                        Phase::Preparing
                    } else {
                        Phase::Restoring
                    };
                    plan.progress.wait(
                        phase,
                        "Waiting for retained Workers and Coordinators to recover",
                    );
                    return Ok(None);
                }
                if plan.cancelling() {
                    return Ok(None);
                }
                &mut plan.progress
            }
            Progress::Upgrade {
                source,
                plan,
                serving,
            } => {
                if !active || !*serving {
                    plan.progress.wait(
                        Phase::Provisioning,
                        "Waiting for all Coordinators to serve the new revision",
                    );
                    return Ok(None);
                }
                ensure!(
                    fleet.outgoing.len() + fleet.skipped.len() == source.replicas as usize,
                    "cannot verify every old Worker"
                );
                &mut plan.progress
            }
        };
        let report = coordinators.outgoing_workers(fleet.outgoing.keys().copied());
        if report.is_none() {
            progress.wait(
                Phase::Switching,
                "Waiting for fresh outgoing Worker heartbeats",
            );
        }
        Ok(report)
    }

    pub fn decommission(
        &mut self,
        fleet: &WorkerGroups,
        report: OutgoingWorkers,
        riffle: &RiffleClusterObservation,
    ) -> Result<Action> {
        let spec = self.spec;
        match &mut self.progress {
            Progress::ScaleDown(plan) => plan.progress.advance(
                fleet,
                &spec.scale_down,
                report,
                riffle,
                self.time,
                |fingerprint| Action::Shrink {
                    target: self.target.clone(),
                    fleet: Box::new(fleet.clone()),
                    replicas: spec.replicas,
                    lowest_ordinal: plan.lowest_ordinal,
                    fingerprint,
                },
            ),
            Progress::Upgrade { source, plan, .. } => plan.progress.advance(
                fleet,
                &spec.upgrade.decommission,
                report,
                riffle,
                self.time,
                |fingerprint| Action::Retire {
                    target: self.target.clone(),
                    fleet: Box::new(fleet.clone()),
                    source: source.clone(),
                    reverting: plan.reverting,
                    fingerprint,
                },
            ),
            Progress::Activate(_) => anyhow::bail!("no Workers to decommission"),
        }
    }

    /// Preserve the recovery phase and reset the quiet period on failures.
    pub fn finish(mut self, result: Result<Execution>) -> Result<ReconcileResult> {
        let mut progress = ReconcileProgress::default();
        match self.progress {
            Progress::Activate(_) => {
                result?;
            }
            Progress::ScaleDown(mut plan) => {
                match result {
                    Ok(Execution::Done | Execution::Created(_)) => {}
                    Ok(Execution::ShrinkUnconfirmed(error)) => plan.progress.wait(
                        Phase::Cleaning,
                        format!("Rechecking scale-down after a write error. {error:#}"),
                    ),
                    Err(error) | Ok(Execution::UpdateFailed(error)) => plan.progress.wait(
                        Phase::Preparing,
                        format!("Retaining all Workers. {error:#}"),
                    ),
                }
                // Completed and cancelled operations have no pending step.
                if let Some(message) = plan.progress.message.take() {
                    self.health.update(Reason::ScalingDown, message);
                    progress.scale_down = Some(plan);
                }
            }
            Progress::Upgrade { mut plan, .. } => {
                if let Err(error) = result {
                    plan.progress.wait(
                        Phase::Provisioning,
                        format!("Retaining both Worker revisions. {error:#}"),
                    );
                }
                let message = plan
                    .progress
                    .message
                    .take()
                    .context("missing upgrade step")?;
                self.health.update(Reason::Upgrading, message);
                progress.upgrade = Some(plan);
            }
        }
        Ok(ReconcileResult {
            health: self.health,
            progress,
        })
    }
}

/// Join by ready Pod IP. Registrations for other revisions cannot count toward readiness.
fn worker_health(
    pods: PodReadiness,
    coordinators: &CoordinatorChecks<'_>,
    desired: i32,
) -> (ClusterHealth, Fleet) {
    let PodReadiness {
        count,
        ready,
        scheduling_failure,
    } = pods;
    let counts = coordinators.registration_counts(ready.keys().copied(), desired as usize);
    let healthy = count == desired as usize && ready.len() == count;
    let (reason, message) = if healthy && counts.all_available {
        (
            Reason::WorkersRegistered,
            "All Workers ready and registered on every Coordinator".into(),
        )
    } else if healthy && counts.available > 0 {
        (
            Reason::CoordinatorDegraded,
            "Only some Coordinators report all Workers available".into(),
        )
    } else if let Some(issue) = scheduling_failure {
        (Reason::Unschedulable, issue)
    } else if !coordinators.has_reports() {
        (
            Reason::CoordinatorUnavailable,
            "Waiting for Coordinator HTTP /workers".into(),
        )
    } else {
        (
            Reason::WaitingForWorkers,
            format!("Waiting for {desired} ready, registered Workers"),
        )
    };
    let mut health = ClusterHealth::new(reason, message);
    health.available = counts.available;
    health.registered = counts.registered;
    health.replicas = count;
    health.ready = ready.len();
    (health, ready)
}
