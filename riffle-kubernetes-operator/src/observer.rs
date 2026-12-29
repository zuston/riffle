//! Read-only entry points. Each observer can reach exactly one external API.
use anyhow::Result;

use crate::{
    clients::{ClusterResourceClient, RiffleAdminClient},
    observed::{
        kubernetes::{KubernetesObservation, WorkerPods},
        riffle::RiffleClusterObservation,
    },
    planner::RiffleProbe,
};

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
