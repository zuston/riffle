use std::{
    collections::BTreeMap,
    future::Future,
    net::{IpAddr, SocketAddr},
    time::Duration,
};

use anyhow::{Context, Result, ensure};
use futures::{StreamExt, future::join_all, stream};
use serde::Deserialize;

use crate::{
    api::{COORDINATOR_HTTP_PORT, URPC_PORT, WORKER_HTTP_PORT, WORKER_PORT},
    observed::riffle::{
        CoordinatorRegistrations, CoordinatorReport, RegistrationFacts, WorkerState, WorkerStatus,
    },
    planner::WorkerCommand,
};

/// Finish outstanding requests even if one fails. A subsequent pass will recheck each Worker.
async fn batch<T, F, Fut>(ips: Vec<IpAddr>, request: F) -> Vec<(IpAddr, Result<T>)>
where
    F: Fn(IpAddr) -> Fut,
    Fut: Future<Output = Result<T>>,
{
    stream::iter(ips)
        .map(|ip| {
            let call = request(ip);
            async move { (ip, call.await.with_context(|| format!("Worker {ip}"))) }
        })
        .buffer_unordered(32)
        .collect()
        .await
}

#[derive(Deserialize)]
struct Registration {
    id: String,
    #[serde(flatten)]
    facts: RegistrationFacts,
}

pub struct RiffleAdminClient {
    http: reqwest::Client,
}

impl RiffleAdminClient {
    pub fn new() -> Result<Self> {
        Ok(Self {
            http: reqwest::Client::builder()
                .timeout(Duration::from_secs(4))
                .redirect(reqwest::redirect::Policy::none())
                .no_proxy()
                .build()?,
        })
    }

    async fn get(&self, url: String) -> Result<reqwest::Response> {
        let response = self.http.get(url).send().await?;
        ensure!(
            response.status() == reqwest::StatusCode::OK,
            "{} returned {}",
            response.url(),
            response.status()
        );
        Ok(response)
    }

    async fn probe(&self, host: &str) -> Result<CoordinatorReport> {
        let entries: Vec<Registration> = self
            .get(format!("http://{host}:{COORDINATOR_HTTP_PORT}/workers"))
            .await?
            .json()
            .await?;
        // Only the canonical ID with both managed ports can match a Worker at this IP.
        let suffix = format!("-{WORKER_PORT}-{URPC_PORT}");
        Ok(entries
            .into_iter()
            .filter_map(|entry| {
                let host = entry.id.strip_suffix(&suffix)?;
                let ip = host.parse::<IpAddr>().ok()?;
                (ip.to_string() == host).then_some((ip, entry.facts))
            })
            .collect())
    }

    pub async fn probe_coordinators(&self, hosts: &[String]) -> CoordinatorRegistrations {
        let reports = join_all(
            hosts
                .iter()
                .map(|host| async { self.probe(host).await.ok() }),
        )
        .await;
        CoordinatorRegistrations::new(reports)
    }

    async fn admin(&self, ip: IpAddr, query: &str) -> Result<String> {
        let host = SocketAddr::new(ip, WORKER_HTTP_PORT);
        Ok(self
            .get(format!("http://{host}/admin?{query}"))
            .await?
            .text()
            .await?)
    }

    pub async fn worker_statuses(
        &self,
        ips: Vec<IpAddr>,
    ) -> Result<BTreeMap<IpAddr, WorkerStatus>> {
        batch(ips, |ip| self.status(ip))
            .await
            .into_iter()
            .map(|(ip, result)| result.map(|status| (ip, status)))
            .collect()
    }

    async fn status(&self, ip: IpAddr) -> Result<WorkerStatus> {
        let data = self.admin(ip, "get_state=detail").await?;
        if data.trim_start().starts_with('{') {
            return Ok(serde_json::from_str(&data)?);
        }
        // Older Workers return the plain state even for the detail query.
        let host = SocketAddr::new(ip, WORKER_HTTP_PORT);
        Ok(self
            .get(format!("http://{host}/decommission"))
            .await?
            .json()
            .await?)
    }

    pub async fn worker_states(&self, ips: Vec<IpAddr>) -> BTreeMap<IpAddr, Result<WorkerState>> {
        batch(ips, |ip| async move {
            let raw = self.admin(ip, "get_state").await?;
            Ok(serde_json::from_value(serde_json::Value::String(
                raw.trim().into(),
            ))?)
        })
        .await
        .into_iter()
        .collect()
    }

    pub async fn update_workers(&self, updates: &BTreeMap<IpAddr, WorkerCommand>) -> Result<()> {
        let results = batch(updates.keys().copied().collect(), |ip| {
            self.update_state(ip, updates[&ip].as_str())
        })
        .await;
        results.into_iter().try_for_each(|(_, result)| result)
    }

    async fn update_state(&self, ip: IpAddr, state: &str) -> Result<()> {
        let reply = self.admin(ip, &format!("update_state={state}")).await?;
        ensure!(reply.trim() == "OK", "Worker rejected {state}: {reply}");
        Ok(())
    }
}

impl WorkerCommand {
    fn as_str(self) -> &'static str {
        match self {
            Self::Activate => "ACTIVE",
            Self::Restore => "CANCEL_DECOMMISSION",
            Self::Exclude => "UNHEALTHY",
            Self::Decommission => "DECOMMISSIONING",
        }
    }
}
