//! Blue-green upgrades and rollback use the same checks with opposite source and target.
use super::{
    Action, ClusterHealth, Completion, Execution, Next, Reason, RiffleProbe, WorkerGroups,
    WorkerOperation, WorkerPlanner,
    decommission::{DecommissionProgress, Phase},
    worker::{Fleet, ready_identity},
};
use crate::{
    api::WorkerSpec,
    observer::{WorkerPods, WorkerRevision},
};
use anyhow::{Context, Result, ensure};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

impl<'a> WorkerOperation<'a> {
    pub(super) fn upgrade(
        a: &'a WorkerRevision,
        b: &'a WorkerRevision,
        spec: &WorkerSpec,
    ) -> Result<Self> {
        let image = &spec.component.image;
        // Reverting the desired image swaps the roles of the two existing revisions.
        let (source, target) = if &a.image == image { (b, a) } else { (a, b) };
        ensure!(
            source.uid != target.uid
                && source.number != target.number
                && &source.image != image
                && &target.image == image,
            "finish or revert the current upgrade before choosing another Worker image"
        );
        ensure!(
            !target.terminating
                && source.replicas == spec.replicas
                && target.replicas == spec.replicas,
            "Worker size or deletion state changed during upgrade"
        );
        Ok(Self::Upgrade { source, target })
    }
}

impl<'a> WorkerPlanner<'a> {
    pub(super) fn begin_upgrade(mut self, source: &WorkerRevision, number: u32) -> Next<'a> {
        self.actions.push(Action::CreateRevision {
            number,
            replicas: self.desired.worker.replicas,
        });
        let mut health = ClusterHealth::new(
            Reason::Upgrading,
            "Waiting for the new Worker revision".into(),
        );
        health.ready_coordinators = self.observed.kubernetes.coordinator.ready_replicas;
        // Only the create receipt can supply the new StatefulSet UID.
        let completion = Completion::Provisioning {
            source: source.clone(),
            now: self.observed.time.sampled_at,
        };
        self.complete(health, completion, Ok(None))
    }

    pub(super) fn plan_upgrade(
        mut self,
        source: &WorkerRevision,
        target: &WorkerRevision,
        previous: Option<&WorkerUpgrade>,
    ) -> Next<'a> {
        self.actions.push(Action::Maintain {
            revision: target.clone(),
        });
        let (health, _) = self.worker_health(target);
        let mut plan = WorkerUpgrade::plan(source, target, previous, self.observed.time.sampled_at);
        let step = plan.advance(&mut self, source, target);
        self.complete(health, Completion::Upgrade(plan), step)
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkerUpgrade {
    from_image: String,
    to_image: String,
    from_uid: String,
    to_uid: String,
    started_at: DateTime<Utc>,
    reverting: bool,
    #[serde(flatten)]
    progress: DecommissionProgress,
}

impl WorkerUpgrade {
    pub fn provisioning(
        source: &WorkerRevision,
        target: &WorkerRevision,
        now: DateTime<Utc>,
    ) -> Self {
        let mut plan = Self::plan(source, target, None, now);
        plan.progress.phase = Phase::Provisioning;
        plan
    }

    fn plan(
        source: &WorkerRevision,
        target: &WorkerRevision,
        previous: Option<&Self>,
        now: DateTime<Utc>,
    ) -> Self {
        if let Some(plan) = previous.filter(|p| p.from_uid == source.uid && p.to_uid == target.uid)
        {
            return plan.clone();
        }
        Self {
            from_image: source.image.clone(),
            to_image: target.image.clone(),
            from_uid: source.uid.clone(),
            to_uid: target.uid.clone(),
            started_at: now,
            reverting: previous.is_some_and(|p| p.from_uid == target.uid)
                || source.number > target.number,
            progress: DecommissionProgress::default(),
        }
    }

    fn advance(
        &mut self,
        planner: &mut WorkerPlanner<'_>,
        source: &WorkerRevision,
        target: &WorkerRevision,
    ) -> Result<Option<RiffleProbe>> {
        let spec = &planner.desired.worker;
        let now = planner.observed.time.sampled_at;
        if source.terminating {
            self.progress.note(
                Phase::Cleaning,
                "Waiting for old Worker StatefulSet deletion",
            );
            planner.actions.push(Action::Wait);
            return Ok(None);
        }
        let settings = &spec.upgrade;
        let (started, timeout) = match self.progress.decommission_started_at {
            Some(started) => (started, &settings.decommission.timeout),
            None => (self.started_at, &settings.startup_timeout),
        };
        if now - started >= timeout.duration {
            self.progress.wait(
                Phase::Paused,
                format!("Timeout after {timeout}. Extend the timeout or revert the Worker image"),
            );
            planner.actions.push(Action::Wait);
            return Ok(None);
        }

        let inventory = &planner.observed.kubernetes.worker_pods;
        let fleet = inventory.for_upgrade(source, target, self.reverting)?;
        // Every new Worker must register before activation and serve before switching.
        let serving = planner
            .coordinators
            .new_workers_ready(fleet.retained.keys().copied())?;
        if let Some(probe) = planner.plan_activation(&fleet) {
            return Ok(Some(probe));
        }
        if !fleet.retained_serving(&planner.observed.riffle)? || !serving {
            self.progress.wait(
                Phase::Provisioning,
                "Waiting for all Coordinators to serve the new revision",
            );
            return Ok(None);
        }
        ensure!(
            fleet.outgoing.len() + fleet.skipped.len() == source.replicas as usize,
            "cannot verify every old Worker"
        );
        planner.plan_decommission(
            &mut self.progress,
            &fleet,
            &settings.decommission,
            |fingerprint| Action::Retire {
                target: target.clone(),
                fleet: Box::new(fleet.clone()),
                source: source.clone(),
                reverting: self.reverting,
                fingerprint,
            },
        )
    }

    pub(super) fn finish(
        mut self,
        health: &mut ClusterHealth,
        result: Result<Execution>,
    ) -> Result<Self> {
        if let Err(error) = result {
            self.progress.wait(
                Phase::Provisioning,
                format!("Retaining both Worker revisions. {error:#}"),
            );
        }
        let message = self
            .progress
            .message
            .take()
            .context("missing upgrade step")?;
        health.update(Reason::Upgrading, message);
        Ok(self)
    }
}

impl WorkerPods {
    pub fn for_upgrade(
        &self,
        source: &WorkerRevision,
        target: &WorkerRevision,
        reverting: bool,
    ) -> Result<WorkerGroups> {
        let retained: Fleet = self.owned_by(target).filter_map(ready_identity).collect();
        let outgoing: Fleet = self.owned_by(source).filter_map(ready_identity).collect();
        ensure!(
            retained.len() == target.replicas as usize
                && retained.keys().all(|ip| !outgoing.contains_key(ip)),
            "waiting for the complete new Worker revision ({}/{})",
            retained.len(),
            target.replicas
        );
        // A rollback can leave an unpullable image. Only skip Pods with no Worker history.
        let mut skipped: Vec<_> = self
            .owned_by(source)
            .filter(|p| p.never_started)
            .map(|pod| pod.uid.clone())
            .collect();
        skipped.sort();
        let restoring = if reverting {
            retained.keys().copied().collect()
        } else {
            BTreeSet::new()
        };
        Ok(WorkerGroups {
            outgoing,
            retained,
            restoring,
            skipped,
        })
    }
}
