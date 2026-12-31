//! Each observer reads one API. Only the planner joins the two sets of facts.
use crate::{
    clients::{ClusterResourceClient, RiffleAdminClient},
    planner::RiffleProbe,
};
use anyhow::Result;
use chrono::{DateTime, Utc};
use serde::Deserialize;
use std::{
    collections::{BTreeMap, HashMap},
    net::IpAddr,
};

pub struct Observations {
    pub kubernetes: KubernetesObservation,
    pub riffle: RiffleClusterObservation,
    pub time: ObservationTime,
}

/// The operator owns the clock. Neither API supplies the quiet-period clock or process identity.
#[derive(Clone, Copy)]
pub struct ObservationTime {
    pub sampled_at: DateTime<Utc>,
    pub operator_epoch: DateTime<Utc>,
}

/// Kubernetes workload and Pod facts, independent of Worker registrations.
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

pub struct KubernetesObserver<'a> {
    client: ClusterResourceClient<'a>,
}

impl<'a> KubernetesObserver<'a> {
    pub fn new(client: ClusterResourceClient<'a>) -> Self {
        Self { client }
    }

    pub async fn observe(&self, expected_coordinators: i32) -> Result<KubernetesObservation> {
        let (_, worker_revisions, coordinator) = tokio::try_join!(
            self.client.check_legacy_deployment(),
            self.client.worker_revisions(),
            self.client.coordinator(expected_coordinators),
        )?;
        let worker_pods = if worker_revisions.is_empty() {
            WorkerPods::default()
        } else {
            self.client.worker_pods(&worker_revisions).await?
        };
        Ok(KubernetesObservation {
            coordinator,
            worker_revisions,
            worker_pods,
        })
    }
}

/// Coordinator registrations and Worker responses can disagree.
#[derive(Default)]
pub struct RiffleClusterObservation {
    pub registrations: CoordinatorRegistrations,
    pub worker_states: BTreeMap<IpAddr, Result<WorkerState>>,
    /// None until the planner requests details. A failed query is distinct from an empty group.
    pub decommission_statuses: Option<Result<BTreeMap<IpAddr, WorkerStatus>>>,
}

#[derive(Debug, Deserialize, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum WorkerState {
    Active,
    Healthy,
    CancelDecommission,
    Unhealthy,
    Decommissioning,
    Decommissioned,
}

#[derive(Deserialize)]
pub struct WorkerStatus {
    pub state: WorkerState,
    pub active_applications: u64,
    pub inflight_requests: i64,
    pub received_bytes: u64,
    pub read_bytes: u64,
    pub safe_to_delete: bool,
}

impl WorkerStatus {
    pub fn traffic_counters(&self) -> (u64, u64) {
        (self.received_bytes, self.read_bytes)
    }
}

/// An empty response is different from an unreachable Coordinator.
#[derive(Default)]
pub struct CoordinatorRegistrations {
    reports: Vec<CoordinatorReport>,
    expected: usize,
}

impl CoordinatorRegistrations {
    pub fn new(responses: Vec<Option<CoordinatorReport>>) -> Self {
        let expected = responses.len();
        let reports = responses.into_iter().flatten().collect();
        Self { reports, expected }
    }

    pub fn has_reports(&self) -> bool {
        !self.reports.is_empty()
    }

    pub fn complete(&self) -> bool {
        self.expected > 0 && self.reports.len() == self.expected
    }

    pub fn reports(&self) -> &[CoordinatorReport] {
        &self.reports
    }
}

pub type CoordinatorReport = HashMap<IpAddr, RegistrationFacts>;

/// A Coordinator can still list an instance after the Worker stops responding.
#[derive(Debug, Deserialize, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum RegistrationState {
    Active,
    Unhealthy,
    Decommissioning,
    Decommissioned,
    Lost,
    Excluded,
    #[serde(other)]
    Unknown,
}

#[derive(Deserialize)]
pub struct RegistrationFacts {
    pub status: RegistrationState,
    pub available: bool,
    pub tags: Option<Vec<String>>,
    pub last_heartbeat_age_ms: u64,
}

pub struct RiffleObserver<'a> {
    client: &'a RiffleAdminClient,
}

impl<'a> RiffleObserver<'a> {
    pub fn new(client: &'a RiffleAdminClient) -> Self {
        Self { client }
    }

    pub async fn observe(&self, hosts: &[String]) -> RiffleClusterObservation {
        RiffleClusterObservation {
            registrations: self.client.probe_coordinators(hosts).await,
            ..Default::default()
        }
    }

    /// A supplementary read can only populate service observations.
    pub async fn probe(&self, riffle: &mut RiffleClusterObservation, request: RiffleProbe) {
        match request {
            RiffleProbe::States(ips) => riffle
                .worker_states
                .extend(self.client.worker_states(ips).await),
            RiffleProbe::Details(ips) => {
                riffle.decommission_statuses = Some(self.client.worker_statuses(ips).await);
            }
        }
    }
}
