use std::{
    collections::{BTreeMap, BTreeSet},
    net::IpAddr,
};

use anyhow::{Context, Result, ensure};

use crate::observed::kubernetes::{WorkerPod, WorkerPods, WorkerRevision};

#[derive(Debug, PartialEq, Eq, Clone, serde::Serialize)]
pub struct Identity {
    uid: String,
    restarts: i64,
}

pub type Fleet = BTreeMap<IpAddr, Identity>;

fn ready_identity(pod: &WorkerPod) -> Option<(IpAddr, Identity)> {
    Some((
        pod.ready_ip?,
        Identity {
            uid: pod.uid.clone(),
            restarts: pod.restarts,
        },
    ))
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WorkerGroups {
    pub retained: Fleet,
    pub outgoing: Fleet,
    pub restoring: BTreeSet<IpAddr>,
    pub skipped: Vec<String>,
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

    /// This projection describes Pod readiness only. Service health is decided separately.
    pub(super) fn readiness(&self, revision: &WorkerRevision) -> PodReadiness {
        let mut live = self.owned_by(revision).filter(|p| !p.terminating);
        PodReadiness {
            count: live.clone().count(),
            ready: live.clone().filter_map(ready_identity).collect(),
            scheduling_failure: live.find_map(|pod| pod.scheduling_failure.clone()),
        }
    }
}

pub(super) struct PodReadiness {
    pub count: usize,
    pub ready: Fleet,
    pub scheduling_failure: Option<String>,
}
