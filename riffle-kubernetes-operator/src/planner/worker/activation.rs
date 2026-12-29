use std::{collections::BTreeMap, net::IpAddr};

use anyhow::{Context, Result};

use super::WorkerGroups;
use crate::observed::riffle::{RiffleClusterObservation, WorkerState};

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
    pub fn activation_updates(&self, snapshot: &RiffleClusterObservation) -> WorkerUpdates {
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
