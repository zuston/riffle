//! Record the affected ordinals, restore retained Workers, then shrink after decommissioning.
use anyhow::{Context, Result, ensure};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

use super::{
    Action, ClusterHealth, Completion, Execution, Next, Reason, RiffleProbe, WorkerGroups,
    WorkerPlanner,
    decommission::{DecommissionProgress, Phase},
    worker::ready_identity,
};
use crate::observer::{WorkerPods, WorkerRevision};

impl<'a> WorkerPlanner<'a> {
    pub(super) fn plan_scale_down(
        mut self,
        live: &WorkerRevision,
        previous: Option<&WorkerScaleDown>,
    ) -> Result<Next<'a>> {
        let mut plan = WorkerScaleDown::plan(
            live,
            self.desired.worker.replicas,
            previous.cloned(),
            self.observed.time.sampled_at,
        )?;
        let (health, _) = self.worker_health(live);
        // Never apply the desired Worker size until the Shrink action is authorized.
        let step = plan.advance(&mut self, live);
        Ok(self.complete(health, Completion::ScaleDown(plan), step))
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkerScaleDown {
    worker_uid: String,
    from_replicas: i32,
    to_replicas: i32,
    lowest_ordinal: i32,
    started_at: DateTime<Utc>,
    #[serde(skip)]
    new_plan: bool,
    #[serde(flatten)]
    progress: DecommissionProgress,
}

impl WorkerScaleDown {
    fn plan(
        live: &WorkerRevision,
        desired: i32,
        previous: Option<Self>,
        now: DateTime<Utc>,
    ) -> Result<Self> {
        let mut lowest_ordinal = desired;
        if let Some(old) = previous {
            ensure!(
                old.worker_uid == live.uid
                    && (1..=1000).contains(&old.from_replicas)
                    && old.lowest_ordinal > 0
                    && old.lowest_ordinal <= old.to_replicas,
                "unexpected Worker identity or ordinal during scale-down"
            );
            if old.progress.phase == Phase::Cleaning {
                ensure!(
                    old.to_replicas == desired,
                    "wait for scale-down cleanup before changing replicas"
                );
                if live.replicas == desired {
                    return Ok(old);
                }
            }
            ensure!(
                old.from_replicas == live.replicas,
                "unexpected StatefulSet size during scale-down"
            );
            if old.to_replicas == desired {
                return Ok(old);
            }
            // The old plan may have excluded only a subset of its outgoing Workers.
            lowest_ordinal = lowest_ordinal.min(old.lowest_ordinal);
        }
        Ok(Self {
            worker_uid: live.uid.clone(),
            from_replicas: live.replicas,
            to_replicas: desired,
            lowest_ordinal,
            started_at: now,
            new_plan: true,
            progress: DecommissionProgress::default(),
        })
    }

    pub fn removed_ordinals(&self) -> std::ops::Range<i32> {
        self.to_replicas..self.from_replicas
    }

    pub fn worker_uid(&self) -> &str {
        &self.worker_uid
    }

    fn cancelling(&self) -> bool {
        self.to_replicas >= self.from_replicas
    }

    fn advance(
        &mut self,
        planner: &mut WorkerPlanner<'_>,
        live: &WorkerRevision,
    ) -> Result<Option<RiffleProbe>> {
        let inventory = &planner.observed.kubernetes.worker_pods;
        let spec = &planner.desired.worker;
        let now = planner.observed.time.sampled_at;
        if self.progress.phase == Phase::Cleaning && live.replicas == self.to_replicas {
            if inventory.contains_any(live, self.removed_ordinals()) {
                self.progress.note(
                    Phase::Cleaning,
                    "Waiting for removed Worker Pods to terminate",
                );
            }
            planner.actions.push(Action::Wait);
            return Ok(None);
        }
        if self.new_plan {
            self.new_plan = false;
            // Commit the selected ordinals before issuing any Worker commands.
            self.progress
                .note(Phase::Preparing, "Recording the Worker scale-down plan");
            planner.actions.push(Action::Wait);
            return Ok(None);
        }
        let timeout = &spec.scale_down.timeout;
        if !self.cancelling() && now - self.started_at >= timeout.duration {
            self.progress.wait(
                Phase::Paused,
                "Scale-down timed out. Extend the timeout or restore the replica count",
            );
            planner.actions.push(Action::Wait);
            return Ok(None);
        }

        let fleet = inventory.for_scale_down(live, self.to_replicas, self.lowest_ordinal)?;
        if let Some(probe) = planner.plan_activation(&fleet) {
            return Ok(Some(probe));
        }
        if !fleet.retained_serving(&planner.observed.riffle)?
            || !planner
                .coordinators
                .retained_workers_ready(fleet.retained.keys().copied())?
        {
            let phase = if fleet.restoring.is_empty() {
                Phase::Preparing
            } else {
                Phase::Restoring
            };
            self.progress.wait(
                phase,
                "Waiting for retained Workers and Coordinators to recover",
            );
            return Ok(None);
        }
        // Cancellation completes only after previously excluded Workers can serve again.
        if self.cancelling() {
            return Ok(None);
        }
        planner.plan_decommission(
            &mut self.progress,
            &fleet,
            &spec.scale_down,
            |fingerprint| Action::Shrink {
                target: live.clone(),
                fleet: Box::new(fleet.clone()),
                replicas: spec.replicas,
                lowest_ordinal: self.lowest_ordinal,
                fingerprint,
            },
        )
    }

    pub(super) fn finish(
        mut self,
        health: &mut ClusterHealth,
        result: Result<Execution>,
    ) -> Option<Self> {
        match result {
            Ok(Execution::ShrinkUnconfirmed(error)) => self.progress.wait(
                Phase::Cleaning,
                format!("Rechecking scale-down after a write error. {error:#}"),
            ),
            Err(error) => self.progress.wait(
                Phase::Preparing,
                format!("Retaining all Workers. {error:#}"),
            ),
            Ok(_) => {}
        }
        // A completed or cancelled plan has no pending step.
        let message = self.progress.message.take()?;
        health.update(Reason::ScalingDown, message);
        Some(self)
    }
}

impl WorkerPods {
    pub fn for_scale_down(
        &self,
        live: &WorkerRevision,
        desired: i32,
        lowest_ordinal: i32,
    ) -> Result<WorkerGroups> {
        let owned: BTreeMap<_, _> = self.owned_by(live).map(|pod| (pod.ordinal, pod)).collect();
        ensure!(
            owned.len() == live.replicas as usize,
            "waiting for the complete Worker StatefulSet"
        );
        let mut fleet = WorkerGroups::default();
        for ordinal in 0..live.replicas {
            let pod = owned
                .get(&ordinal)
                .with_context(|| format!("missing Worker {ordinal}"))?;
            if ordinal >= desired && pod.never_started {
                fleet.skipped.push(pod.uid.clone());
                continue;
            }
            let (ip, id) =
                ready_identity(pod).with_context(|| format!("Worker {ordinal} is not ready"))?;
            ensure!(
                !fleet.outgoing.contains_key(&ip) && !fleet.retained.contains_key(&ip),
                "duplicate Worker IP"
            );
            if ordinal >= desired {
                fleet.outgoing.insert(ip, id);
            } else {
                fleet.retained.insert(ip, id);
                if ordinal >= lowest_ordinal {
                    fleet.restoring.insert(ip);
                }
            }
        }
        Ok(fleet)
    }
}
