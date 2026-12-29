use anyhow::Result;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use super::{DecommissionProgress, Phase, WorkerGroups, WorkerRevision};
use crate::{api::WorkerSpec, observed::kubernetes::WorkerPods};

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkerUpgrade {
    from_image: String,
    to_image: String,
    from_uid: String,
    to_uid: String,
    started_at: DateTime<Utc>,
    pub(super) reverting: bool,
    #[serde(flatten)]
    pub(super) progress: DecommissionProgress,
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

    pub fn plan(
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

    pub(super) fn prepare(
        &mut self,
        spec: &WorkerSpec,
        target: &WorkerRevision,
        inventory: &WorkerPods,
        source: &WorkerRevision,
        now: DateTime<Utc>,
    ) -> Result<Option<WorkerGroups>> {
        if source.terminating {
            self.progress.note(
                Phase::Cleaning,
                "Waiting for old Worker StatefulSet deletion",
            );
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
            return Ok(None);
        }
        inventory
            .for_upgrade(source, target, self.reverting)
            .map(Some)
    }
}
