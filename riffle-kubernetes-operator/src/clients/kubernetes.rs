mod ownership;
mod pod;
mod revision;
mod workers;

use ownership::ControllerOwnership;
use pod::PodScheduling;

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
    api::{ListParams, Patch, PatchParams, PostParams},
    core::{ApiResource, DynamicObject, GroupVersionKind, NamespaceResourceScope, Selector},
    runtime::{Controller, watcher},
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};

use crate::{
    api::{ClusterMeta, Component, DesiredCluster},
    observed::kubernetes::CoordinatorWorkload,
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
