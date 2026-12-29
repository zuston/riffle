use anyhow::{Context, Result, ensure};
use k8s_openapi::api::apps::v1::StatefulSet;
use kube::{
    ResourceExt,
    api::{DeleteParams, Patch, PatchParams},
    core::params::Preconditions,
};
use serde_json::json;

use super::{ClusterResourceClient, ControllerOwnership, check_replicas, pod, revision};
use crate::{
    api::{Component, DesiredCluster},
    observed::kubernetes::{WorkerPods, WorkerRevision},
    resources,
};

impl ClusterResourceClient<'_> {
    pub async fn worker_pods(&self, revisions: &[WorkerRevision]) -> Result<WorkerPods> {
        let pods = self.list_pods(Component::Worker).await?;
        Ok(WorkerPods::new(
            pods.into_iter()
                .filter_map(|pod| pod::project(pod, revisions).transpose())
                .collect::<Result<_>>()?,
        ))
    }

    fn read_revision(&self, set: &StatefulSet) -> Result<WorkerRevision> {
        let meta = self.meta;
        ensure!(
            set.is_controlled_by(&meta.uid),
            "foreign Worker StatefulSet"
        );
        let revision = revision::project(set)?;
        ensure!(
            revision.name == resources::worker_set_name(&meta.name, revision.number),
            "unexpected name for Worker revision {}",
            revision.number
        );
        Ok(revision)
    }

    pub async fn worker_revisions(&self) -> Result<Vec<WorkerRevision>> {
        let selector = self.selector(Component::Worker);
        self.api::<StatefulSet>()
            .list(&selector)
            .await?
            .items
            .iter()
            .map(|set| self.read_revision(set))
            .collect()
    }

    pub async fn ensure_revision(
        &self,
        spec: &DesiredCluster,
        number: u32,
        expected: Option<&WorkerRevision>,
    ) -> Result<WorkerRevision> {
        let desired = resources::worker_set(self.meta, spec, number)?;
        let live = self
            .ensure(desired, |live, desired| {
                let Some(live) = live else {
                    ensure!(
                        expected.is_none(),
                        "Worker revision disappeared before apply"
                    );
                    return Ok(());
                };
                check_replicas(live, desired)?;
                let current = revision::project(live)?;
                ensure!(
                    Some(&current) == expected && current.image == revision::image(desired)?,
                    "refusing to replace a Worker revision or image in place"
                );
                Ok(())
            })
            .await?;
        let revision = self.read_revision(&live)?;
        ensure!(
            revision.number == number
                && revision.replicas == spec.worker.replicas
                && revision.image == spec.worker.component.image
                && !revision.terminating
                && expected.is_none_or(|prior| prior.uid == revision.uid),
            "unexpected Worker revision after apply"
        );
        Ok(revision)
    }

    async fn checked_version(&self, expected: &WorkerRevision) -> Result<String> {
        let live = self.api::<StatefulSet>().get(&expected.name).await?;
        ensure!(
            !expected.terminating && self.read_revision(&live)? == *expected,
            "Worker revision changed during cleanup"
        );
        live.resource_version()
            .context("missing StatefulSet resource version")
    }

    pub async fn retire(
        &self,
        source: &WorkerRevision,
        target: &WorkerRevision,
        fingerprint: &str,
    ) -> Result<()> {
        let version = self.checked_version(source).await?;
        self.checked_version(target).await?;
        self.check_parent(|spec, status| {
            ensure!(
                source.uid != target.uid
                    && status.can_retire(source, target, fingerprint)
                    && spec.worker.component.image == target.image,
                "upgrade cleanup intent changed"
            );
            Ok(())
        })
        .await?;
        let mut params = DeleteParams::foreground();
        params.preconditions = Some(Preconditions {
            uid: Some(source.uid.clone()),
            resource_version: Some(version),
        });
        self.api::<StatefulSet>()
            .delete(&source.name, &params)
            .await?;
        Ok(())
    }

    pub async fn shrink(
        &self,
        live: &WorkerRevision,
        replicas: i32,
        fingerprint: &str,
    ) -> Result<()> {
        let version = self.checked_version(live).await?;
        self.check_parent(|spec, status| {
            ensure!(
                (1..live.replicas).contains(&replicas)
                    && spec.worker.replicas == replicas
                    && status.can_shrink(live, replicas, fingerprint),
                "scale-down cleanup intent changed"
            );
            Ok(())
        })
        .await?;
        let patch =
            json!({"metadata": {"resourceVersion": version}, "spec": {"replicas": replicas}});
        self.api::<StatefulSet>()
            .patch(&live.name, &PatchParams::default(), &Patch::Merge(patch))
            .await?;
        Ok(())
    }
}
