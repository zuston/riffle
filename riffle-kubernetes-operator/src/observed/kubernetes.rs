//! Kubernetes resource facts only. No Riffle registrations or service state.
use std::net::IpAddr;

#[derive(Default)]
pub struct KubernetesObservation {
    pub coordinator: CoordinatorWorkload,
    pub worker_revisions: Vec<WorkerRevision>,
    pub worker_pods: WorkerPods,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerRevision {
    pub name: String,
    pub uid: String,
    pub number: u32,
    pub image: String,
    pub replicas: i32,
    pub terminating: bool,
}

/// The adapter verifies the owner before assigning an ordinal to a Worker.
pub struct WorkerPod {
    pub revision_uid: String,
    pub ordinal: i32,
    pub uid: String,
    pub terminating: bool,
    pub ready_ip: Option<IpAddr>,
    pub restarts: i64,
    pub never_started: bool,
    pub scheduling_failure: Option<String>,
}

#[derive(Default)]
pub struct CoordinatorWorkload {
    pub ready_replicas: i32,
    pub scheduling_failure: Option<String>,
}

#[derive(Default)]
pub struct WorkerPods {
    workers: Vec<WorkerPod>,
}

impl WorkerPods {
    pub fn new(workers: Vec<WorkerPod>) -> Self {
        Self { workers }
    }

    pub fn owned_by<'a>(
        &'a self,
        revision: &'a WorkerRevision,
    ) -> impl Iterator<Item = &'a WorkerPod> + Clone {
        self.workers
            .iter()
            .filter(|p| p.revision_uid == revision.uid)
    }

    pub fn contains_any(&self, revision: &WorkerRevision, ordinals: std::ops::Range<i32>) -> bool {
        self.owned_by(revision)
            .any(|pod| ordinals.contains(&pod.ordinal))
    }
}
