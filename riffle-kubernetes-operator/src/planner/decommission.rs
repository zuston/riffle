//! Shared exclusion, decommissioning and quiet-period checks for both removal paths.
use super::{
    Action, RiffleProbe, WorkerCommand, WorkerGroups, WorkerPlanner, WorkerUpdates,
    worker::OutgoingWorkers,
};
use crate::{
    api::DecommissionSettings,
    observer::{Observations, WorkerState, WorkerStatus},
};
use anyhow::{Result, ensure};
use chrono::{DateTime, TimeDelta, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

#[derive(Default, Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Phase {
    #[default]
    Preparing,
    Provisioning,
    Restoring,
    Switching,
    Decommissioning,
    Cleaning,
    Paused,
}

#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DecommissionProgress {
    pub phase: Phase,
    // Only this pass's condition text. The CR stores it in status.conditions.
    #[serde(skip)]
    pub message: Option<String>,
    pub decommission_started_at: Option<DateTime<Utc>>,
    stable_since: Option<DateTime<Utc>>,
    last_sample: Option<DateTime<Utc>>,
    fingerprint: Option<String>,
    #[serde(default)]
    decommissioned_workers: usize,
    remaining_app_registrations: Option<u64>,
}

impl WorkerPlanner<'_> {
    /// Blue-green upgrades and scale-down require the same evidence for removal.
    pub(super) fn plan_decommission(
        &mut self,
        progress: &mut DecommissionProgress,
        fleet: &WorkerGroups,
        settings: &DecommissionSettings,
        cleanup: impl FnOnce(String) -> Action,
    ) -> Result<Option<RiffleProbe>> {
        let outgoing = &fleet.outgoing;
        let Some(report) = self.coordinators.outgoing_workers(outgoing.keys().copied()) else {
            progress.wait(
                Phase::Switching,
                "Waiting for fresh outgoing Worker heartbeats",
            );
            return Ok(None);
        };
        let riffle = &self.observed.riffle;
        if !outgoing.is_empty() && riffle.decommission_statuses.is_none() {
            return Ok(Some(RiffleProbe::Details(
                outgoing.keys().copied().collect(),
            )));
        }
        let action = progress.advance(fleet, settings, report, self.observed, cleanup)?;
        self.actions.push(action);
        Ok(None)
    }
}

impl WorkerStatus {
    fn finished(&self) -> bool {
        self.state == WorkerState::Decommissioned
            && self.safe_to_delete
            && self.active_applications == 0
            && self.inflight_requests == 0
    }
}

impl DecommissionProgress {
    pub fn note(&mut self, phase: Phase, message: impl Into<String>) {
        self.phase = phase;
        self.message = Some(message.into());
    }

    pub fn wait(&mut self, phase: Phase, message: impl Into<String>) {
        self.stable_since = None;
        self.last_sample = None;
        self.fingerprint = None;
        self.note(phase, message);
    }

    fn quiet(&mut self, fingerprint: &str, period: TimeDelta, now: DateTime<Utc>) -> bool {
        let continuous = self
            .last_sample
            .is_some_and(|last| last <= now && now - last <= TimeDelta::seconds(30));
        if !continuous || self.fingerprint.as_deref() != Some(fingerprint) {
            self.stable_since = Some(now);
        }
        self.last_sample = Some(now);
        self.fingerprint = Some(fingerprint.to_owned());
        now - *self.stable_since.get_or_insert(now) >= period
    }

    fn advance(
        &mut self,
        fleet: &WorkerGroups,
        settings: &DecommissionSettings,
        report: OutgoingWorkers,
        observed: &Observations,
        cleanup: impl FnOnce(String) -> Action,
    ) -> Result<Action> {
        let time = observed.time;
        let riffle = &observed.riffle;
        use Phase::{Cleaning, Decommissioning, Switching};
        let outgoing = &fleet.outgoing;
        let empty = BTreeMap::new();
        let statuses = match &riffle.decommission_statuses {
            None => &empty,
            Some(Ok(statuses)) => statuses,
            Some(Err(error)) => anyhow::bail!("{error:#}"),
        };
        ensure!(
            statuses.keys().eq(outgoing.keys()),
            "incomplete outgoing Worker snapshot"
        );
        let remaining: u64 = statuses.values().map(|s| s.active_applications).sum();
        self.decommissioned_workers = statuses.values().filter(|s| s.finished()).count();
        self.remaining_app_registrations = Some(remaining);
        self.decommission_started_at.get_or_insert(time.sampled_at);

        let serving: WorkerUpdates = statuses
            .iter()
            .filter(|(_, s)| s.state.serving())
            .map(|(ip, _)| (*ip, WorkerCommand::Exclude))
            .collect();
        if !serving.is_empty() {
            self.wait(Switching, "Excluding outgoing Workers from new assignments");
            return Ok(Action::Update(serving));
        }
        if !report.excluded {
            self.wait(
                Switching,
                "Waiting for every Coordinator to confirm exclusion",
            );
            return Ok(Action::Wait);
        }

        let pending: WorkerUpdates = statuses
            .iter()
            .filter(|(_, s)| s.state == WorkerState::Unhealthy)
            .map(|(ip, _)| (*ip, WorkerCommand::Decommission))
            .collect();
        if !pending.is_empty() {
            self.wait(Decommissioning, "Requested graceful Worker decommission");
            return Ok(Action::Update(pending));
        }
        if self.decommissioned_workers != outgoing.len() || !report.decommissioned {
            self.wait(
                Decommissioning,
                format!("Waiting for Workers, {remaining} application registrations remain"),
            );
            return Ok(Action::Wait);
        }

        // Restarting the operator, replacing a Pod or observing any new traffic starts a new window.
        let counters: BTreeMap<_, _> = statuses
            .iter()
            .map(|(ip, s)| (ip, s.traffic_counters()))
            .collect();
        let sample = serde_json::to_vec(&(
            time.operator_epoch,
            outgoing,
            &fleet.retained,
            &fleet.skipped,
            counters,
        ))?;
        let fingerprint = format!("{:x}", Sha256::digest(sample));
        let period = &settings.stable_period;
        if !self.quiet(&fingerprint, period.duration, time.sampled_at) {
            self.note(
                Decommissioning,
                format!("Verifying zero traffic for {period}"),
            );
            return Ok(Action::Wait);
        }

        // Persist Cleaning once before executing the conditional write on a later pass.
        let confirmed = self.phase == Cleaning;
        self.note(Cleaning, "All outgoing Workers are safe to remove");
        Ok(if confirmed {
            cleanup(fingerprint)
        } else {
            Action::Wait
        })
    }
}
