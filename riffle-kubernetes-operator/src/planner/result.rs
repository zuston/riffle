use serde::{Deserialize, Serialize};

use super::worker::{WorkerScaleDown, WorkerUpgrade};

/// The only durable input to the planner besides the user's desired spec.
#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReconcileProgress {
    pub scale_down: Option<WorkerScaleDown>,
    pub upgrade: Option<WorkerUpgrade>,
}

pub struct ReconcileResult {
    pub health: ClusterHealth,
    pub progress: ReconcileProgress,
}

#[derive(Debug, Serialize, PartialEq, Eq, Clone, Copy)]
pub enum Reason {
    StartingCoordinator,
    CoordinatorUnavailable,
    CoordinatorDegraded,
    WorkersRegistered,
    WaitingForWorkers,
    Unschedulable,
    Blocked,
    Upgrading,
    ScalingDown,
}

pub struct ClusterHealth {
    pub reason: Reason,
    pub message: String,
    pub replicas: usize,
    pub ready: usize,
    pub registered: usize,
    pub available: usize,
    pub ready_coordinators: i32,
}

impl ClusterHealth {
    pub fn new(reason: Reason, message: String) -> Self {
        Self {
            reason,
            message,
            replicas: 0,
            ready: 0,
            registered: 0,
            available: 0,
            ready_coordinators: 0,
        }
    }

    pub fn update(&mut self, reason: Reason, message: String) {
        self.reason = reason;
        self.message = message;
    }
}
