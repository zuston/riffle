//! Pure cluster decisions. A probe requests missing evidence and authorizes no writes.
//! A complete plan lists writes in order and carries the state needed to interpret their result.
mod result;
mod worker;

use std::net::IpAddr;

use anyhow::Result;
use chrono::{DateTime, Utc};

use crate::{
    api::DesiredCluster,
    observed::{Observations, kubernetes::WorkerRevision, riffle::RiffleClusterObservation},
};

pub use worker::WorkerCommand;
use worker::{
    CoordinatorChecks, WorkerGroups, WorkerOperation, WorkerPlanner, WorkerUpdates, WorkerUpgrade,
};

pub use result::{ClusterHealth, Reason, ReconcileProgress, ReconcileResult};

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
    Execute(ReconcilePlan<'a>),
}

pub struct ReconcilePlan<'a> {
    desired: &'a DesiredCluster,
    actions: Vec<Action>,
    completion: Completion<'a>,
}

enum Completion<'a> {
    Waiting(ClusterHealth),
    Provisioning {
        source: WorkerRevision,
        ready: i32,
        now: DateTime<Utc>,
    },
    Workers {
        planner: Box<WorkerPlanner<'a>>,
        error: Option<anyhow::Error>,
    },
}

impl ReconcilePlan<'_> {
    pub fn actions(&self) -> &[Action] {
        &self.actions
    }

    pub fn desired(&self) -> &DesiredCluster {
        self.desired
    }

    /// A command acknowledgement never counts as a fresh service observation.
    pub fn finish(self, result: Result<Execution>) -> Result<ReconcileResult> {
        // A failed resource write cannot advance any durable operation. The controller
        // preserves its last recorded phase, including an already applied shrink.
        let receipt = result?;
        match self.completion {
            Completion::Waiting(health) => Ok(ReconcileResult {
                health,
                progress: ReconcileProgress::default(),
            }),
            Completion::Provisioning { source, ready, now } => {
                let Execution::Created(target) = receipt else {
                    anyhow::bail!("missing new Worker revision identity");
                };
                let mut health = ClusterHealth::new(
                    Reason::Upgrading,
                    "Waiting for the new Worker revision".into(),
                );
                health.ready_coordinators = ready;
                Ok(ReconcileResult {
                    health,
                    progress: ReconcileProgress {
                        upgrade: Some(WorkerUpgrade::provisioning(&source, &target, now)),
                        scale_down: None,
                    },
                })
            }
            Completion::Workers { planner, error } => planner.finish(match (error, receipt) {
                (Some(error), _) | (_, Execution::UpdateFailed(error)) => Err(error),
                (None, receipt) => Ok(receipt),
            }),
        }
    }
}

pub struct ClusterPlanner;

impl ClusterPlanner {
    pub fn plan<'a>(
        desired: &'a DesiredCluster,
        observed: &'a Observations,
        progress: &ReconcileProgress,
    ) -> Result<Next<'a>> {
        let spec = &desired.worker;
        let coordinators = CoordinatorChecks::new(
            &observed.riffle.registrations,
            spec.heartbeat_interval(),
            desired.coordinator.exclusive_tags()?,
        );
        let now = observed.time.sampled_at;
        let sets = &observed.kubernetes.worker_revisions;
        let operation = WorkerOperation::select(sets, spec, progress, now)?;
        let replicas = desired.coordinator.replicas;
        let ready = observed.kubernetes.coordinator.ready_replicas;
        let mut actions = vec![
            Action::EnsureSharedResources,
            Action::EnsureCoordinator {
                replicas,
                require_ready: matches!(operation, WorkerOperation::Start) && ready >= replicas,
            },
        ];

        if matches!(operation, WorkerOperation::Start) && ready < replicas {
            let mut health = match &observed.kubernetes.coordinator.scheduling_failure {
                Some(message) => ClusterHealth::new(Reason::Unschedulable, message.clone()),
                None => ClusterHealth::new(
                    Reason::StartingCoordinator,
                    "Waiting for Coordinator listeners".into(),
                ),
            };
            health.ready_coordinators = ready;
            actions.push(Action::Wait);
            return Ok(Next::Execute(ReconcilePlan {
                desired,
                actions,
                completion: Completion::Waiting(health),
            }));
        }

        // A new revision has no identity yet. Only the create receipt can supply it.
        // Never direct Worker commands at Pods from a previous incarnation of that name.
        let target = match &operation {
            WorkerOperation::Start => {
                actions.push(Action::CreateRevision {
                    number: 1,
                    replicas: spec.replicas,
                });
                let mut health = ClusterHealth::new(
                    Reason::WaitingForWorkers,
                    "Waiting for the first Worker revision".into(),
                );
                health.ready_coordinators = ready;
                return Ok(Next::Execute(ReconcilePlan {
                    desired,
                    actions,
                    completion: Completion::Waiting(health),
                }));
            }
            WorkerOperation::BeginUpgrade { source, number } => {
                actions.push(Action::CreateRevision {
                    number: *number,
                    replicas: spec.replicas,
                });
                return Ok(Next::Execute(ReconcilePlan {
                    desired,
                    actions,
                    completion: Completion::Provisioning {
                        source: (*source).clone(),
                        ready,
                        now,
                    },
                }));
            }
            WorkerOperation::ScaleUp { live, to } => {
                actions.push(Action::ScaleUp {
                    revision: (*live).clone(),
                    from: live.replicas,
                    to: *to,
                });
                *live
            }
            WorkerOperation::Maintain { live } | WorkerOperation::Upgrade { target: live, .. } => {
                actions.push(Action::Maintain {
                    revision: (*live).clone(),
                });
                *live
            }
            // Applying the desired spec here would bypass graceful removal.
            WorkerOperation::ScaleDown { live, .. } => *live,
        };

        let mut planner = WorkerPlanner::new(
            spec,
            target,
            &observed.kubernetes,
            coordinators,
            observed.time,
            progress,
            operation,
        )?;
        let step = Self::workers(&mut planner, &observed.riffle, &mut actions);
        let error = match step {
            Ok(Some(probe)) => return Ok(Next::Observe(probe)),
            Ok(None) => None,
            Err(error) => Some(error),
        };
        Ok(Next::Execute(ReconcilePlan {
            desired,
            actions,
            completion: Completion::Workers {
                planner: Box::new(planner),
                error,
            },
        }))
    }

    fn workers(
        planner: &mut WorkerPlanner<'_>,
        riffle: &RiffleClusterObservation,
        actions: &mut Vec<Action>,
    ) -> Result<Option<RiffleProbe>> {
        let Some(fleet) = planner.prepare()? else {
            actions.push(Action::Wait);
            return Ok(None);
        };
        let missing: Vec<_> = fleet
            .retained
            .keys()
            .filter(|ip| !riffle.worker_states.contains_key(ip))
            .copied()
            .collect();
        if !missing.is_empty() {
            return Ok(Some(RiffleProbe::States(missing)));
        }
        let updates = fleet.activation_updates(riffle);
        if !updates.is_empty() {
            actions.push(Action::Update(updates));
        }
        let Some(report) = planner.after_activation(&fleet, riffle)? else {
            return Ok(None);
        };
        if !fleet.outgoing.is_empty() && riffle.decommission_statuses.is_none() {
            return Ok(Some(RiffleProbe::Details(
                fleet.outgoing.keys().copied().collect(),
            )));
        }
        actions.push(planner.decommission(&fleet, report, riffle)?);
        Ok(None)
    }
}
