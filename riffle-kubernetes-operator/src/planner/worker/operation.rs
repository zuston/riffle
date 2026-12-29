use anyhow::{Context, Result, bail, ensure};
use chrono::{DateTime, Utc};

use super::{WorkerRevision, WorkerScaleDown};
use crate::{api::WorkerSpec, planner::ReconcileProgress};

/// Select one validated change and bind it to the observed revision.
pub enum WorkerOperation<'a> {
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
        plan: WorkerScaleDown,
    },
    Upgrade {
        source: &'a WorkerRevision,
        target: &'a WorkerRevision,
    },
}

impl<'a> WorkerOperation<'a> {
    pub fn select(
        sets: &'a [WorkerRevision],
        spec: &WorkerSpec,
        progress: &ReconcileProgress,
        now: DateTime<Utc>,
    ) -> Result<Self> {
        let image = &spec.component.image;
        let previous = progress.scale_down.clone();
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
                    let plan = WorkerScaleDown::plan(live, spec.replicas, previous, now)?;
                    return Ok(Self::ScaleDown { live, plan });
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
            [a, b] => {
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
            _ => bail!("more than two Worker revisions on this cluster"),
        }
    }
}
