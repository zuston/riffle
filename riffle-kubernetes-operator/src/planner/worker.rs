//! Worker availability, activation and Coordinator registration checks.
use std::{
    collections::{BTreeMap, BTreeSet, HashSet},
    net::IpAddr,
};

use anyhow::{Context, Result, ensure};

use super::{Action, ClusterHealth, Completion, Next, Reason, RiffleProbe, WorkerPlanner};
use crate::observer::{
    CoordinatorRegistrations, CoordinatorReport, RegistrationFacts, RegistrationState,
    RiffleClusterObservation, WorkerPod, WorkerRevision, WorkerState,
};

impl<'a> WorkerPlanner<'a> {
    pub(super) fn plan_maintain(mut self, live: &WorkerRevision) -> Next<'a> {
        self.actions.push(Action::Maintain {
            revision: live.clone(),
        });
        self.activate_ready(live)
    }

    pub(super) fn activate_ready(mut self, live: &WorkerRevision) -> Next<'a> {
        let (mut health, retained) = self.worker_health(live);
        let fleet = WorkerGroups {
            retained,
            ..Default::default()
        };
        if let Some(probe) = self.plan_activation(&fleet) {
            return Next::Observe(probe);
        }
        let step = fleet.retained_serving(&self.observed.riffle).map(|active| {
            if !active {
                health.update(Reason::WaitingForWorkers, "Activating ready Workers".into());
            }
            None
        });
        self.complete(health, Completion::Standard, step)
    }

    /// Request missing states first. Keep valid commands even if another probe failed.
    pub(super) fn plan_activation(&mut self, fleet: &WorkerGroups) -> Option<RiffleProbe> {
        let riffle = &self.observed.riffle;
        let missing: Vec<_> = fleet
            .retained
            .keys()
            .filter(|ip| !riffle.worker_states.contains_key(ip))
            .copied()
            .collect();
        if !missing.is_empty() {
            return Some(RiffleProbe::States(missing));
        }
        let updates = fleet.activation_updates(riffle);
        if !updates.is_empty() {
            self.actions.push(Action::Update(updates));
        }
        None
    }

    /// Only registrations for ready Pods of this revision count toward health.
    pub(super) fn worker_health(&self, target: &WorkerRevision) -> (ClusterHealth, Fleet) {
        let kubernetes = &self.observed.kubernetes;
        let desired = self.desired.worker.replicas;
        let coordinators = &self.coordinators;
        let mut live = kubernetes
            .worker_pods
            .owned_by(target)
            .filter(|p| !p.terminating);
        let count = live.clone().count();
        let ready: Fleet = live.clone().filter_map(ready_identity).collect();
        let scheduling_failure = live.find_map(|pod| pod.scheduling_failure.clone());
        let counts = coordinators.registration_counts(ready.keys().copied(), desired as usize);
        let healthy = count == desired as usize && ready.len() == count;
        let (reason, message) = if healthy && counts.all_available {
            (
                Reason::WorkersRegistered,
                "All Workers ready and registered on every Coordinator".into(),
            )
        } else if healthy && counts.available > 0 {
            (
                Reason::CoordinatorDegraded,
                "Only some Coordinators report all Workers available".into(),
            )
        } else if let Some(issue) = scheduling_failure {
            (Reason::Unschedulable, issue)
        } else if !coordinators.has_reports() {
            (
                Reason::CoordinatorUnavailable,
                "Waiting for Coordinator HTTP /workers".into(),
            )
        } else {
            (
                Reason::WaitingForWorkers,
                format!("Waiting for {desired} ready, registered Workers"),
            )
        };
        let mut health = ClusterHealth::new(reason, message);
        health.available = counts.available;
        health.registered = counts.registered;
        health.replicas = count;
        health.ready = ready.len();
        health.ready_coordinators = kubernetes.coordinator.ready_replicas;
        (health, ready)
    }
}

#[derive(Debug, PartialEq, Eq, Clone, serde::Serialize)]
pub struct Identity {
    uid: String,
    restarts: i64,
}

pub type Fleet = BTreeMap<IpAddr, Identity>;

pub(super) fn ready_identity(pod: &WorkerPod) -> Option<(IpAddr, Identity)> {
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerCommand {
    Activate,
    Restore,
    Exclude,
    Decommission,
}

pub type WorkerUpdates = BTreeMap<IpAddr, WorkerCommand>;

impl WorkerState {
    pub(super) fn serving(self) -> bool {
        matches!(
            self,
            Self::Active | Self::Healthy | Self::CancelDecommission
        )
    }
}

impl WorkerGroups {
    fn activation_updates(&self, snapshot: &RiffleClusterObservation) -> WorkerUpdates {
        self.retained
            .keys()
            .filter_map(|&ip| {
                let command = match snapshot.worker_states.get(&ip)?.as_ref().ok()? {
                    WorkerState::Unhealthy => WorkerCommand::Activate,
                    WorkerState::Decommissioning | WorkerState::Decommissioned
                        if self.restoring.contains(&ip) =>
                    {
                        WorkerCommand::Restore
                    }
                    _ => return None,
                };
                Some((ip, command))
            })
            .collect()
    }

    /// Only this pass's observations can confirm service, even after a successful command.
    pub fn retained_serving(&self, snapshot: &RiffleClusterObservation) -> Result<bool> {
        let mut serving = true;
        for ip in self.retained.keys() {
            match snapshot
                .worker_states
                .get(ip)
                .context("missing retained Worker state")?
            {
                Ok(state) => serving &= state.serving(),
                Err(error) => anyhow::bail!("{error:#}"),
            }
        }
        Ok(serving)
    }
}

pub(super) struct RegistrationCounts {
    pub registered: usize,
    pub available: usize,
    pub all_available: bool,
}

pub(super) struct OutgoingWorkers {
    pub excluded: bool,
    pub decommissioned: bool,
}

pub struct CoordinatorChecks<'a> {
    registrations: &'a CoordinatorRegistrations,
    max_age_ms: u64,
    exclusive_tags: HashSet<String>,
}

impl<'a> CoordinatorChecks<'a> {
    pub fn new(
        registrations: &'a CoordinatorRegistrations,
        heartbeat_interval: u64,
        exclusive_tags: HashSet<String>,
    ) -> Self {
        Self {
            registrations,
            max_age_ms: 15_000.max(3_000_u64.saturating_mul(heartbeat_interval)),
            exclusive_tags,
        }
    }

    pub fn has_reports(&self) -> bool {
        self.registrations.has_reports()
    }

    fn fresh<'r>(
        &self,
        report: &'r CoordinatorReport,
        ip: IpAddr,
    ) -> Option<&'r RegistrationFacts> {
        report
            .get(&ip)
            .filter(|r| r.last_heartbeat_age_ms <= self.max_age_ms)
    }

    // Match the Coordinator's list_available(&[]) for jobs without required tags.
    fn eligible(&self, entry: &RegistrationFacts) -> bool {
        entry.available
            && (self.exclusive_tags.is_empty()
                || entry
                    .tags
                    .as_ref()
                    .is_some_and(|tags| tags.iter().all(|tag| !self.exclusive_tags.contains(tag))))
    }

    // Count live registrations for status, even when the heartbeat is too old for removal.
    pub fn registration_counts(
        &self,
        workers: impl IntoIterator<Item = IpAddr>,
        desired: usize,
    ) -> RegistrationCounts {
        let ids: Vec<_> = workers.into_iter().collect();
        let mut registered = 0;
        let mut available = 0;
        for report in self.registrations.reports() {
            // Never combine partial registrations from different Coordinators.
            let mut found = 0;
            let mut serving = false;
            for id in &ids {
                if let Some(entry) = report.get(id) {
                    found += 1;
                    serving |= self.eligible(entry);
                }
            }
            registered = registered.max(found);
            if serving && found == desired {
                available += 1;
            }
        }
        RegistrationCounts {
            registered,
            available,
            all_available: self.registrations.complete()
                && available == self.registrations.reports().len(),
        }
    }

    /// Missing registrations block activation. Inactive Workers still need to be activated.
    pub fn new_workers_ready(&self, workers: impl IntoIterator<Item = IpAddr>) -> Result<bool> {
        ensure!(
            self.registrations.complete(),
            "waiting for every Coordinator to report Workers"
        );
        let ids: Vec<_> = workers.into_iter().collect();
        let mut ready = true;
        for report in self.registrations.reports() {
            let mut serving = false;
            for id in &ids {
                let entry = self
                    .fresh(report, *id)
                    .context("waiting for every new Worker to register")?;
                ready &= entry.available && entry.status == RegistrationState::Active;
                serving |= self.eligible(entry);
            }
            // A Worker on the way out cannot provide availability for its replacement.
            ready &= serving;
        }
        Ok(ready)
    }

    pub fn retained_workers_ready(
        &self,
        workers: impl IntoIterator<Item = IpAddr>,
    ) -> Result<bool> {
        if !self.registrations.complete() {
            return Ok(false);
        }
        let ids: Vec<_> = workers.into_iter().collect();
        for report in self.registrations.reports() {
            let mut available = false;
            for id in &ids {
                let entry = self
                    .fresh(report, *id)
                    .context("missing retained Worker heartbeat")?;
                if entry.status != RegistrationState::Active {
                    return Ok(false);
                }
                available |= self.eligible(entry);
            }
            ensure!(
                available,
                "no retained Worker is available on a Coordinator"
            );
        }
        Ok(true)
    }

    pub fn outgoing_workers(
        &self,
        workers: impl IntoIterator<Item = IpAddr>,
    ) -> Option<OutgoingWorkers> {
        if !self.registrations.complete() {
            return None;
        }
        let mut excluded = true;
        let mut decommissioned = true;
        for id in workers {
            for report in self.registrations.reports() {
                let entry = self.fresh(report, id)?;
                excluded &= !entry.available
                    && matches!(
                        entry.status,
                        RegistrationState::Unhealthy
                            | RegistrationState::Decommissioning
                            | RegistrationState::Decommissioned
                    );
                decommissioned &= entry.status == RegistrationState::Decommissioned;
            }
        }
        Some(OutgoingWorkers {
            excluded,
            decommissioned,
        })
    }
}
