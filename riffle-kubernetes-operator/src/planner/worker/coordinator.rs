//! Quorum, availability and removal rules over already collected registrations.
use crate::observed::riffle::{
    CoordinatorRegistrations, CoordinatorReport, RegistrationFacts, RegistrationState,
};
use anyhow::{Context, Result, ensure};
use std::{collections::HashSet, net::IpAddr};

pub(crate) struct RegistrationCounts {
    pub registered: usize,
    pub available: usize,
    pub all_available: bool,
}

pub(crate) struct OutgoingWorkers {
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
