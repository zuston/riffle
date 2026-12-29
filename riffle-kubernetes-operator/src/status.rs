use anyhow::{Context, Result};
use chrono::{SecondsFormat, Utc};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::{
    api::ClusterMeta,
    observed::kubernetes::WorkerRevision,
    planner::{ClusterHealth, Reason, ReconcileProgress, ReconcileResult},
};

#[derive(Clone, Copy)]
pub struct ClusterStatus<'a> {
    value: &'a Value,
}

impl<'a> ClusterStatus<'a> {
    pub fn new(value: &'a Value) -> Self {
        Self { value }
    }

    pub fn progress(self) -> Result<ReconcileProgress> {
        if self.value.is_null() {
            return Ok(ReconcileProgress::default());
        }
        let progress =
            ReconcileProgress::deserialize(self.value).context("invalid operation status")?;
        anyhow::ensure!(
            progress.scale_down.is_none() || progress.upgrade.is_none(),
            "conflicting Worker operations in status"
        );
        Ok(progress)
    }

    pub fn can_retire(
        self,
        source: &WorkerRevision,
        target: &WorkerRevision,
        fingerprint: &str,
    ) -> bool {
        let recorded = &self.value["upgrade"];
        recorded["fromUid"] == source.uid
            && recorded["toUid"] == target.uid
            && cleanup_confirmed(recorded, fingerprint)
    }

    pub fn can_shrink(self, live: &WorkerRevision, replicas: i32, fingerprint: &str) -> bool {
        let recorded = &self.value["scaleDown"];
        recorded["workerUid"] == live.uid
            && recorded["fromReplicas"] == live.replicas
            && recorded["toReplicas"] == replicas
            && cleanup_confirmed(recorded, fingerprint)
    }

    // Preserve even an unreadable plan for recovery, but restart the quiet period after a gap.
    fn interrupted(self, operation: &str) -> Value {
        let mut progress = self.value[operation].clone();
        if progress.is_object() {
            for key in ["stableSince", "lastSample", "fingerprint"] {
                progress[key] = Value::Null;
            }
        }
        progress
    }

    pub fn differs(self, patch: &Value) -> bool {
        differs(patch, self.value)
    }

    fn ready_transition(self, ready: &str) -> Option<&'a str> {
        self.value["conditions"]
            .as_array()?
            .iter()
            .find(|condition| condition["type"] == "Ready" && condition["status"] == ready)
            .and_then(|condition| condition["lastTransitionTime"].as_str())
    }
}

fn cleanup_confirmed(recorded: &Value, fingerprint: &str) -> bool {
    recorded["phase"] == "Cleaning" && recorded["fingerprint"] == fingerprint
}

/// In a merge patch a null field removes the previous value.
fn differs(patch: &Value, live: &Value) -> bool {
    if let Some(fields) = patch.as_object() {
        return fields.iter().any(|(key, value)| differs(value, &live[key]));
    }
    patch != live
}

impl Reason {
    fn phase(self) -> &'static str {
        match self {
            Self::CoordinatorDegraded => "Degraded",
            Self::WorkersRegistered => "Ready",
            Self::Upgrading => "Upgrading",
            Self::ScalingDown => "ScalingDown",
            Self::Blocked => "Blocked",
            _ => "Pending",
        }
    }
}

impl ClusterStatus<'_> {
    /// Keep the v1alpha1 Pod-name list at the wire boundary. The planner uses ordinals.
    pub fn render(
        self,
        meta: &ClusterMeta,
        spec: &Value,
        result: &ReconcileResult,
        revisions: &[WorkerRevision],
    ) -> Result<Value> {
        let progress = &result.progress;
        let mut scale_down = serde_json::to_value(&progress.scale_down)?;
        if let Some(plan) = &progress.scale_down {
            let revision = revisions
                .iter()
                .find(|r| r.uid == plan.worker_uid())
                .context("missing scale-down revision")?;
            scale_down["workersToRemove"] = plan
                .removed_ordinals()
                .map(|ordinal| Value::String(format!("{}-{ordinal}", revision.name)))
                .collect();
        }
        Ok(self.patch(
            meta,
            spec,
            &result.health,
            serde_json::to_value(&progress.upgrade)?,
            scale_down,
        ))
    }

    pub fn blocked(self, meta: &ClusterMeta, spec: &Value, error: &anyhow::Error) -> Value {
        self.patch(
            meta,
            spec,
            &ClusterHealth::new(Reason::Blocked, format!("{error:#}")),
            self.interrupted("upgrade"),
            self.interrupted("scaleDown"),
        )
    }

    fn patch(
        self,
        meta: &ClusterMeta,
        spec: &Value,
        health: &ClusterHealth,
        upgrade: Value,
        scale_down: Value,
    ) -> Value {
        let count = spec["coordinator"]["replicas"]
            .as_i64()
            .unwrap_or(2)
            .clamp(1, 2) as i32;
        let workers = spec["worker"]["replicas"].as_i64().unwrap_or_default();
        let phase = health.reason.phase();
        let ready = if matches!(phase, "Ready" | "Degraded") {
            "True"
        } else {
            "False"
        };
        let transition = self
            .ready_transition(ready)
            .map(str::to_owned)
            .unwrap_or_else(|| Utc::now().to_rfc3339_opts(SecondsFormat::Secs, true));
        json!({
            "observedGeneration": meta.generation,
            "phase": phase,
            "coordinatorEndpoint": meta.coordinator_endpoint(),
            "coordinatorEndpoints": meta.endpoints(count),
            "availableCoordinators": health.available,
            "replicas": health.replicas,
            "readyReplicas": health.ready,
            "registeredReplicas": health.registered,
            "display": {
                "coordinators": format!("{}/{count}", health.ready_coordinators),
                "workers": format!("{}/{workers}", health.ready),
                "registered": format!("{}/{workers}", health.registered),
            },
            "conditions": [{
                "type": "Ready",
                "status": ready,
                "reason": health.reason,
                "message": health.message,
                "observedGeneration": meta.generation,
                "lastTransitionTime": transition,
            }],
            "upgrade": upgrade,
            "scaleDown": scale_down,
        })
    }
}
