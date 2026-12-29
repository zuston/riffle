use anyhow::{Result, ensure};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use super::{DecommissionProgress, Phase, WorkerGroups, WorkerRevision};
use crate::{api::WorkerSpec, observed::kubernetes::WorkerPods};

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkerScaleDown {
    worker_uid: String,
    from_replicas: i32,
    to_replicas: i32,
    pub(super) lowest_ordinal: i32,
    started_at: DateTime<Utc>,
    #[serde(skip)]
    new_plan: bool,
    #[serde(flatten)]
    pub(super) progress: DecommissionProgress,
}

impl WorkerScaleDown {
    pub fn plan(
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

    pub fn cancelling(&self) -> bool {
        self.to_replicas >= self.from_replicas
    }

    pub(super) fn prepare(
        &mut self,
        spec: &WorkerSpec,
        live: &WorkerRevision,
        inventory: &WorkerPods,
        now: DateTime<Utc>,
    ) -> Result<Option<WorkerGroups>> {
        if self.progress.phase == Phase::Cleaning && live.replicas == self.to_replicas {
            if inventory.contains_any(live, self.removed_ordinals()) {
                self.progress.note(
                    Phase::Cleaning,
                    "Waiting for removed Worker Pods to terminate",
                );
            }
            return Ok(None);
        }
        if self.new_plan {
            self.new_plan = false;
            // Commit the selected ordinals before issuing any Worker commands.
            self.progress
                .note(Phase::Preparing, "Recording the Worker scale-down plan");
            return Ok(None);
        }
        let timeout = &spec.scale_down.timeout;
        if !self.cancelling() && now - self.started_at >= timeout.duration {
            self.progress.wait(
                Phase::Paused,
                "Scale-down timed out. Extend the timeout or restore the replica count",
            );
            return Ok(None);
        }
        inventory
            .for_scale_down(live, self.to_replicas, self.lowest_ordinal)
            .map(Some)
    }
}
