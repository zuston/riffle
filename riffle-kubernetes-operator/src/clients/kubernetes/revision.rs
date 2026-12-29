use anyhow::{Context, Result, ensure};
use k8s_openapi::api::apps::v1::StatefulSet;
use kube::ResourceExt;

use crate::{api::REVISION, observed::kubernetes::WorkerRevision};

pub(super) fn image(set: &StatefulSet) -> Result<&str> {
    set.spec
        .template
        .spec
        .as_ref()
        .and_then(|pod| pod.containers.iter().find(|c| c.name == "worker"))
        .and_then(|container| container.image.as_deref())
        .context("missing Worker image")
}

pub(super) fn project(set: &StatefulSet) -> Result<WorkerRevision> {
    let number = set
        .labels()
        .get(REVISION)
        .context("missing Worker revision")?
        .parse()?;
    ensure!(number > 0, "invalid Worker revision");
    ensure!(
        set.spec
            .ordinals
            .as_ref()
            .is_none_or(|o| o.start.unwrap_or_default() == 0),
        "expected zero-based Worker ordinals"
    );
    Ok(WorkerRevision {
        name: set.name_any(),
        uid: set.uid().context("missing Worker StatefulSet UID")?,
        number,
        image: image(set)?.to_owned(),
        replicas: set.spec.replicas.unwrap_or(1),
        terminating: set.metadata.deletion_timestamp.is_some(),
    })
}
