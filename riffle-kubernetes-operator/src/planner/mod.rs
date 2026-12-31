//! Select one operation, request missing observations or return an ordered plan.
//! Only a subsequent observation can confirm the effects of a Worker command.
mod decommission;
mod scale_down;
mod scale_up;
mod upgrade;
mod worker;

use anyhow::{Context, Result, bail, ensure};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::net::IpAddr;

use crate::{
    api::{DesiredCluster, WorkerSpec},
    observer::{Observations, WorkerRevision},
};
use scale_down::WorkerScaleDown;
use upgrade::WorkerUpgrade;
pub use worker::WorkerCommand;
use worker::{CoordinatorChecks, WorkerGroups, WorkerUpdates};

pub struct ClusterPlanner;

impl ClusterPlanner {
    pub fn plan<'a>(
        desired: &'a DesiredCluster,
        observed: &'a Observations,
        progress: &ReconcileProgress,
    ) -> Result<Next<'a>> {
        use WorkerOperation::*;

        let coordinators = CoordinatorChecks::new(
            &observed.riffle.registrations,
            desired.worker.heartbeat_interval(),
            desired.coordinator.exclusive_tags()?,
        );
        let operation = WorkerOperation::select(
            &observed.kubernetes.worker_revisions,
            &desired.worker,
            progress,
        )?;
        let replicas = desired.coordinator.replicas;
        let require_ready = matches!(operation, WorkerOperation::Start)
            && observed.kubernetes.coordinator.ready_replicas >= replicas;
        let planner = WorkerPlanner {
            desired,
            observed,
            coordinators,
            actions: vec![
                Action::EnsureSharedResources,
                Action::EnsureCoordinator {
                    replicas,
                    require_ready,
                },
            ],
        };
        Ok(match operation {
            Start => planner.plan_start(),
            Maintain { live } => planner.plan_maintain(live),
            ScaleUp { live, to } => planner.plan_scale_up(live, to),
            ScaleDown { live } => planner.plan_scale_down(live, progress.scale_down.as_ref())?,
            BeginUpgrade { source, number } => planner.begin_upgrade(source, number),
            Upgrade { source, target } => {
                planner.plan_upgrade(source, target, progress.upgrade.as_ref())
            }
        })
    }
}

/// Select one validated change and bind it to the observed revision.
enum WorkerOperation<'a> {
    Start,
    BeginUpgrade {
        source: &'a WorkerRevision,
        number: u32,
    },
    Maintain {
        live: &'a WorkerRevision,
    },
    ScaleUp {
        live: &'a WorkerRevision,
        to: i32,
    },
    ScaleDown {
        live: &'a WorkerRevision,
    },
    Upgrade {
        source: &'a WorkerRevision,
        target: &'a WorkerRevision,
    },
}

impl<'a> WorkerOperation<'a> {
    fn select(
        sets: &'a [WorkerRevision],
        spec: &WorkerSpec,
        progress: &ReconcileProgress,
    ) -> Result<Self> {
        let image = &spec.component.image;
        let previous = &progress.scale_down;
        ensure!(
            previous.is_none() || sets.len() == 1,
            "expected one Worker revision during scale-down"
        );
        match sets {
            [] => {
                ensure!(
                    progress.upgrade.is_none(),
                    "both Worker revisions disappeared during upgrade"
                );
                Ok(Self::Start)
            }
            [live] => {
                ensure!(!live.terminating, "waiting for Worker StatefulSet deletion");
                if &live.image != image {
                    ensure!(
                        previous.is_none() && spec.replicas == live.replicas,
                        "finish scaling Workers before upgrading"
                    );
                    let target_number = live
                        .number
                        .checked_add(1)
                        .context("Worker revision overflow")?;
                    return Ok(Self::BeginUpgrade {
                        source: live,
                        number: target_number,
                    });
                }
                // A cancelled shrink must restore excluded Workers even when the size matches.
                if previous.is_some() || spec.replicas < live.replicas {
                    return Ok(Self::ScaleDown { live });
                }
                if spec.replicas > live.replicas {
                    Ok(Self::ScaleUp {
                        live,
                        to: spec.replicas,
                    })
                } else {
                    Ok(Self::Maintain { live })
                }
            }
            [a, b] => Self::upgrade(a, b, spec),
            _ => bail!("more than two Worker revisions on this cluster"),
        }
    }
}

/// Only the selected scenario can add Worker actions to the shared resource plan.
struct WorkerPlanner<'a> {
    desired: &'a DesiredCluster,
    observed: &'a Observations,
    coordinators: CoordinatorChecks<'a>,
    actions: Vec<Action>,
}

impl<'a> WorkerPlanner<'a> {
    fn plan_start(mut self) -> Next<'a> {
        let coordinator = &self.observed.kubernetes.coordinator;
        let mut health = if coordinator.ready_replicas < self.desired.coordinator.replicas {
            self.actions.push(Action::Wait);
            match &coordinator.scheduling_failure {
                Some(message) => ClusterHealth::new(Reason::Unschedulable, message.clone()),
                None => ClusterHealth::new(
                    Reason::StartingCoordinator,
                    "Waiting for Coordinator listeners".into(),
                ),
            }
        } else {
            self.actions.push(Action::CreateRevision {
                number: 1,
                replicas: self.desired.worker.replicas,
            });
            ClusterHealth::new(
                Reason::WaitingForWorkers,
                "Waiting for the first Worker revision".into(),
            )
        };
        health.ready_coordinators = coordinator.ready_replicas;
        self.complete(health, Completion::Standard, Ok(None))
    }

    fn complete(
        self,
        health: ClusterHealth,
        completion: Completion,
        step: Result<Option<RiffleProbe>>,
    ) -> Next<'a> {
        // A probe discards the tentative plan. On a Worker error, keep any valid
        // commands already selected and report the error after executing them.
        let error = match step {
            Ok(Some(probe)) => return Next::Observe(probe),
            Ok(None) => None,
            Err(error) => Some(error),
        };
        Next::Execute(Box::new(ReconcilePlan {
            desired: self.desired,
            actions: self.actions,
            health,
            completion,
            error,
        }))
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum RiffleProbe {
    States(Vec<IpAddr>),
    Details(Vec<IpAddr>),
}

#[derive(Debug, PartialEq, Eq)]
pub enum Action {
    EnsureSharedResources,
    EnsureCoordinator {
        replicas: i32,
        require_ready: bool,
    },
    CreateRevision {
        number: u32,
        replicas: i32,
    },
    ScaleUp {
        revision: WorkerRevision,
        from: i32,
        to: i32,
    },
    Maintain {
        revision: WorkerRevision,
    },
    Update(WorkerUpdates),
    Shrink {
        target: WorkerRevision,
        fleet: Box<WorkerGroups>,
        replicas: i32,
        lowest_ordinal: i32,
        fingerprint: String,
    },
    Retire {
        source: WorkerRevision,
        target: WorkerRevision,
        fleet: Box<WorkerGroups>,
        reverting: bool,
        fingerprint: String,
    },
    Wait,
}

pub enum Execution {
    Done,
    UpdateFailed(anyhow::Error),
    Created(WorkerRevision),
    // The API server may already have committed the patch.
    ShrinkUnconfirmed(anyhow::Error),
}

pub enum Next<'a> {
    Observe(RiffleProbe),
    Execute(Box<ReconcilePlan<'a>>),
}

pub struct ReconcilePlan<'a> {
    desired: &'a DesiredCluster,
    actions: Vec<Action>,
    health: ClusterHealth,
    completion: Completion,
    error: Option<anyhow::Error>,
}

/// The plan keeps only the state needed to interpret the execution receipt.
enum Completion {
    Standard,
    Provisioning {
        source: WorkerRevision,
        now: DateTime<Utc>,
    },
    ScaleDown(WorkerScaleDown),
    Upgrade(WorkerUpgrade),
}

impl ReconcilePlan<'_> {
    pub fn actions(&self) -> &[Action] {
        &self.actions
    }

    pub fn desired(&self) -> &DesiredCluster {
        self.desired
    }

    pub fn finish(self, execution: Result<Execution>) -> Result<ReconcileResult> {
        // A failed Kubernetes write must not advance a durable operation.
        let receipt = execution?;
        let result = match (self.error, receipt) {
            (Some(error), _) | (_, Execution::UpdateFailed(error)) => Err(error),
            (None, receipt) => Ok(receipt),
        };
        let mut health = self.health;
        let mut progress = ReconcileProgress::default();
        match self.completion {
            Completion::Standard => {
                result?;
            }
            Completion::Provisioning { source, now } => {
                let Execution::Created(target) = result? else {
                    bail!("missing new Worker revision identity");
                };
                progress.upgrade = Some(WorkerUpgrade::provisioning(&source, &target, now));
            }
            Completion::ScaleDown(plan) => progress.scale_down = plan.finish(&mut health, result),
            Completion::Upgrade(plan) => progress.upgrade = Some(plan.finish(&mut health, result)?),
        }
        Ok(ReconcileResult { health, progress })
    }
}

/// The only durable input to the planner besides the user's desired spec.
#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReconcileProgress {
    pub scale_down: Option<WorkerScaleDown>,
    pub upgrade: Option<WorkerUpgrade>,
}

pub struct ReconcileResult {
    pub health: ClusterHealth,
    pub progress: ReconcileProgress,
}

#[derive(Debug, Serialize, PartialEq, Eq, Clone, Copy)]
pub enum Reason {
    StartingCoordinator,
    CoordinatorUnavailable,
    CoordinatorDegraded,
    WorkersRegistered,
    WaitingForWorkers,
    Unschedulable,
    Blocked,
    Upgrading,
    ScalingDown,
}

pub struct ClusterHealth {
    pub reason: Reason,
    pub message: String,
    pub replicas: usize,
    pub ready: usize,
    pub registered: usize,
    pub available: usize,
    pub ready_coordinators: i32,
}

impl ClusterHealth {
    pub fn new(reason: Reason, message: String) -> Self {
        Self {
            reason,
            message,
            replicas: 0,
            ready: 0,
            registered: 0,
            available: 0,
            ready_coordinators: 0,
        }
    }

    pub fn update(&mut self, reason: Reason, message: String) {
        self.reason = reason;
        self.message = message;
    }
}
