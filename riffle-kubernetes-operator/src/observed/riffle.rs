//! Riffle service facts only. Coordinator registrations and Worker responses can disagree.
use std::{
    collections::{BTreeMap, HashMap},
    net::IpAddr,
};

use anyhow::Result;
use serde::Deserialize;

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
