//! Two independent sources of facts and the sampling context for one reconciliation.
pub mod kubernetes;
pub mod riffle;

use chrono::{DateTime, Utc};

use kubernetes::KubernetesObservation;
use riffle::RiffleClusterObservation;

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
