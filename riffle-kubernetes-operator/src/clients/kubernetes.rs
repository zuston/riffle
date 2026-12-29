//! Kubernetes I/O, conditional writes and conversion to workload and Pod observations.
use std::fmt::Debug;

use anyhow::{Context, Result, ensure};
use k8s_openapi::{
    api::{
        apps::v1::{Deployment, StatefulSet},
        core::v1::Pod,
    },
    apimachinery::pkg::apis::meta::v1::OwnerReference,
};
use kube::{
    Api, Client, Resource, ResourceExt,
    api::{DeleteParams, ListParams, Patch, PatchParams, PostParams},
    core::{
        ApiResource, DynamicObject, GroupVersionKind, NamespaceResourceScope, Selector,
        params::Preconditions,
    },
    runtime::{Controller, watcher},
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};

use crate::{
    api::{ClusterMeta, Component, DesiredCluster, REVISION},
    observer::{CoordinatorWorkload, WorkerPod, WorkerPods, WorkerRevision},
    resources,
    status::ClusterStatus,
};

pub(crate) struct RiffleClusters {
    client: Client,
    resource: ApiResource,
    api: Api<DynamicObject>,
}

impl RiffleClusters {
    pub(crate) async fn connect(namespace: &str) -> Result<Self> {
        Ok(Self::new(namespace, Client::try_default().await?))
    }

    fn new(namespace: &str, client: Client) -> Self {
        let resource = ApiResource::from_gvk_with_plural(
            &GroupVersionKind::gvk("riffle.io", "v1alpha1", "RiffleCluster"),
            "riffleclusters",
        );
        let api = Api::namespaced_with(client.clone(), namespace, &resource);
        Self {
            client,
            resource,
            api,
        }
    }

    pub(crate) fn controller(&self) -> Controller<DynamicObject> {
        Controller::new_with(
            self.api.clone(),
            watcher::Config::default(),
            self.resource.clone(),
        )
    }

    /// Queue entries can outlive the object whose name they carry.
    pub(crate) async fn current(&self, event: &DynamicObject) -> Result<Option<DynamicObject>> {
        let live = self.api.get_opt(&event.name_any()).await?;
        Ok(live.filter(|live| {
            live.metadata.uid == event.metadata.uid && live.metadata.deletion_timestamp.is_none()
        }))
    }

    pub(crate) fn resources<'a>(&'a self, meta: &'a ClusterMeta) -> ClusterResourceClient<'a> {
        ClusterResourceClient {
            clusters: self,
            meta,
        }
    }

    pub(crate) async fn update_status(
        &self,
        name: &str,
        version: &str,
        status: Value,
    ) -> Result<Option<String>> {
        let patch = json!({
            "metadata": {"resourceVersion": version},
            "status": status,
        });
        let saved = self
            .api
            .patch_status(name, &PatchParams::default(), &Patch::Merge(patch))
            .await?;
        Ok(saved.resource_version())
    }
}

#[derive(Clone, Copy)]
pub(crate) struct ClusterResourceClient<'a> {
    clusters: &'a RiffleClusters,
    meta: &'a ClusterMeta,
}

impl<'a> ClusterResourceClient<'a> {
    pub fn meta(&self) -> &'a ClusterMeta {
        self.meta
    }

    fn api<T: Resource<DynamicType = (), Scope = NamespaceResourceScope>>(&self) -> Api<T> {
        Api::namespaced(self.clusters.client.clone(), &self.meta.namespace)
    }

    fn selector(&self, role: Component) -> ListParams {
        let selector: Selector = role.labels(&self.meta.name).into_iter().collect();
        ListParams::default().labels_from(&selector)
    }

    pub async fn check_legacy_deployment(&self) -> Result<()> {
        let name = self.meta.component_name(Component::Coordinator);
        if let Some(legacy) = self.api::<Deployment>().get_opt(&name).await? {
            ensure!(
                !legacy.is_controlled_by(&self.meta.uid),
                "Legacy coordinator Deployment detected. Migrate to a new RiffleCluster."
            );
        }
        Ok(())
    }

    async fn list_pods(&self, role: Component) -> Result<Vec<Pod>> {
        Ok(self.api::<Pod>().list(&self.selector(role)).await?.items)
    }

    pub async fn coordinator(&self, expected: i32) -> Result<CoordinatorWorkload> {
        let name = self.meta.component_name(Component::Coordinator);
        let Some(set) = self.api::<StatefulSet>().get_opt(&name).await? else {
            return Ok(CoordinatorWorkload::default());
        };
        ensure!(
            set.is_controlled_by(&self.meta.uid) && set.metadata.deletion_timestamp.is_none(),
            "unexpected Coordinator owner or deletion"
        );
        let ready = set
            .status
            .as_ref()
            .and_then(|s| s.ready_replicas)
            .unwrap_or_default();
        let scheduling_failure = if ready < expected {
            let uid = set.uid().context("missing Coordinator identity")?;
            self.list_pods(Component::Coordinator)
                .await?
                .iter()
                .filter(|pod| pod.is_controlled_by(&uid))
                .find_map(PodScheduling::scheduling_failure)
        } else {
            None
        };
        Ok(CoordinatorWorkload {
            ready_replicas: ready,
            scheduling_failure,
        })
    }

    pub async fn worker_pods(&self, revisions: &[WorkerRevision]) -> Result<WorkerPods> {
        let pods = self.list_pods(Component::Worker).await?;
        Ok(WorkerPods::new(
            pods.into_iter()
                .filter_map(|pod| project_worker_pod(pod, revisions).transpose())
                .collect::<Result<_>>()?,
        ))
    }

    fn read_revision(&self, set: &StatefulSet) -> Result<WorkerRevision> {
        let meta = self.meta;
        ensure!(
            set.is_controlled_by(&meta.uid),
            "foreign Worker StatefulSet"
        );
        let revision = project_revision(set)?;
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

    pub async fn ensure_shared(&self, spec: &DesiredCluster) -> Result<()> {
        let config = resources::config_map(self.meta, spec)?;
        let services = resources::services(self.meta, spec.coordinator.replicas);
        self.ensure(config, |_, _| Ok(())).await?;
        for service in services {
            self.ensure(service, |_, _| Ok(())).await?;
        }
        Ok(())
    }

    pub async fn ensure_coordinator_set(
        &self,
        spec: &DesiredCluster,
        require_ready: bool,
    ) -> Result<()> {
        let desired = resources::coordinator_set(self.meta, spec)?;
        let applied = self
            .ensure(desired, |live, desired| {
                if let Some(live) = live {
                    check_replicas(live, desired)?;
                }
                Ok(())
            })
            .await?;
        if require_ready {
            let ready = applied
                .status
                .and_then(|s| s.ready_replicas)
                .unwrap_or_default();
            ensure!(
                ready >= spec.coordinator.replicas,
                "Coordinator readiness changed during startup"
            );
        }
        Ok(())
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
                let current = project_revision(live)?;
                ensure!(
                    Some(&current) == expected && current.image == worker_image(desired)?,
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
    /// A 404 must lead to CREATE. An upsert here could adopt a concurrent creator's resource.
    async fn ensure<T>(
        &self,
        mut desired: T,
        check: impl FnOnce(Option<&T>, &T) -> Result<()>,
    ) -> Result<T>
    where
        T: Resource<DynamicType = (), Scope = NamespaceResourceScope>
            + Clone
            + Debug
            + DeserializeOwned
            + Serialize,
    {
        let name = desired.name_any();
        ensure!(
            !name.is_empty() && desired.namespace().as_ref() == Some(&self.meta.namespace),
            "invalid resource namespace or name"
        );
        desired.meta_mut().owner_references = Some(vec![OwnerReference {
            api_version: self.clusters.resource.api_version.clone(),
            kind: self.clusters.resource.kind.clone(),
            name: self.meta.name.clone(),
            uid: self.meta.uid.clone(),
            controller: Some(true),
            block_owner_deletion: Some(false),
        }]);
        let api = self.api::<T>();
        let Some(live) = api.get_opt(&name).await? else {
            check(None, &desired)?;
            return Ok(api.create(&PostParams::default(), &desired).await?);
        };
        ensure!(
            live.is_controlled_by(&self.meta.uid),
            "{name} belongs to another owner"
        );
        ensure!(
            live.meta().deletion_timestamp.is_none(),
            "{name} is terminating"
        );
        check(Some(&live), &desired)?;
        desired.meta_mut().resource_version = Some(
            live.resource_version()
                .context("missing resource version")?,
        );
        Ok(api
            .patch(
                &name,
                &PatchParams::apply("riffle-operator").force(),
                &Patch::Apply(&desired),
            )
            .await?)
    }

    async fn check_parent(
        &self,
        check: impl FnOnce(&DesiredCluster, ClusterStatus<'_>) -> Result<()>,
    ) -> Result<()> {
        let parent = self.clusters.api.get(&self.meta.name).await?;
        ensure!(
            parent.metadata.deletion_timestamp.is_none()
                && ClusterMeta::read(&parent.metadata)? == *self.meta,
            "cluster changed during cleanup"
        );
        let spec = DesiredCluster::deserialize(&parent.data["spec"])
            .context("invalid RiffleCluster spec")?;
        check(&spec, ClusterStatus::new(&parent.data["status"]))
    }
}

fn check_replicas(live: &StatefulSet, desired: &StatefulSet) -> Result<()> {
    ensure!(
        live.spec.replicas.unwrap_or(1) <= desired.spec.replicas.unwrap_or(1),
        "only verified scale-down may reduce a StatefulSet"
    );
    Ok(())
}

trait ControllerOwnership {
    fn is_controlled_by(&self, uid: &str) -> bool;
}

impl<T: Resource> ControllerOwnership for T {
    fn is_controlled_by(&self, uid: &str) -> bool {
        self.owner_references()
            .iter()
            .any(|owner| owner.controller == Some(true) && owner.uid == uid)
    }
}

fn worker_image(set: &StatefulSet) -> Result<&str> {
    set.spec
        .template
        .spec
        .as_ref()
        .and_then(|pod| pod.containers.iter().find(|c| c.name == "worker"))
        .and_then(|container| container.image.as_deref())
        .context("missing Worker image")
}

fn project_revision(set: &StatefulSet) -> Result<WorkerRevision> {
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
        image: worker_image(set)?.to_owned(),
        replicas: set.spec.replicas.unwrap_or(1),
        terminating: set.metadata.deletion_timestamp.is_some(),
    })
}

trait PodScheduling {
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
fn project_worker_pod(pod: Pod, revisions: &[WorkerRevision]) -> Result<Option<WorkerPod>> {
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
