use crate::observed::kubernetes::{WorkerPod, WorkerRevision};
use anyhow::{Context, Result, ensure};
use k8s_openapi::api::core::v1::Pod;
use kube::ResourceExt;

pub(crate) trait PodScheduling {
    fn scheduling_failure(&self) -> Option<String>;
}

impl PodScheduling for Pod {
    fn scheduling_failure(&self) -> Option<String> {
        self.status
            .as_ref()?
            .conditions
            .iter()
            .flatten()
            .find(|condition| {
                condition.type_ == "PodScheduled"
                    && condition.status == "False"
                    && condition.reason.as_deref() == Some("Unschedulable")
            })
            .and_then(|condition| condition.message.clone())
    }
}

/// Ignore unrelated Pods, but fail closed if a managed identity is ambiguous.
pub(super) fn project(pod: Pod, revisions: &[WorkerRevision]) -> Result<Option<WorkerPod>> {
    let Some(owner) = pod
        .owner_references()
        .iter()
        .find(|r| r.controller == Some(true))
    else {
        return Ok(None);
    };
    let Some(revision) = revisions.iter().find(|r| r.uid == owner.uid) else {
        return Ok(None);
    };
    ensure!(
        owner.kind == "StatefulSet" && owner.name == revision.name,
        "unexpected Worker owner"
    );
    let name = pod.name_any();
    let ordinal: i32 = name
        .strip_prefix(&revision.name)
        .and_then(|suffix| suffix.strip_prefix('-'))
        .and_then(|digits| digits.parse().ok())
        .with_context(|| format!("invalid Worker ordinal in {name}"))?;
    ensure!(
        ordinal >= 0 && name == format!("{}-{ordinal}", revision.name),
        "noncanonical Worker name {name}"
    );
    let terminating = pod.metadata.deletion_timestamp.is_some();
    let ready_ip = pod
        .status
        .as_ref()
        .filter(|status| {
            !terminating
                && status
                    .conditions
                    .iter()
                    .flatten()
                    .any(|c| c.type_ == "Ready" && c.status == "True")
        })
        .and_then(|status| status.pod_ip.as_deref()?.parse().ok());
    let restarts = pod
        .status
        .iter()
        .flat_map(|status| status.container_statuses.iter().flatten())
        .map(|c| i64::from(c.restart_count))
        .sum();
    Ok(Some(WorkerPod {
        revision_uid: revision.uid.clone(),
        ordinal,
        uid: pod.uid().context("missing Worker UID")?,
        terminating,
        ready_ip,
        restarts,
        never_started: never_started(&pod),
        scheduling_failure: pod.scheduling_failure(),
    }))
}

fn never_started(pod: &Pod) -> bool {
    let Some(status) = &pod.status else {
        return false;
    };
    if pod.metadata.deletion_timestamp.is_some() || status.phase.as_deref() != Some("Pending") {
        return false;
    }
    let containers = status.container_statuses.as_deref().unwrap_or_default();
    (status.pod_ip.is_none() && containers.is_empty())
        || containers.iter().any(|c| {
            c.name == "worker"
                && c.container_id.is_none()
                && c.restart_count == 0
                && c.state.as_ref().is_some_and(|s| s.waiting.is_some())
                && c.last_state.as_ref().is_none_or(|s| s.terminated.is_none())
        })
}
