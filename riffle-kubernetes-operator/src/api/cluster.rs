use std::{
    collections::{BTreeMap, HashSet},
    sync::LazyLock,
};

use anyhow::{Context, Result, ensure};
use kube::api::ObjectMeta;
use regex::Regex;
use serde::Deserialize;
use serde_json::{Map, Value};

use super::{COORDINATOR_PORT, WorkerSpec, quantity::ComputeResources};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClusterMeta {
    pub name: String,
    pub namespace: String,
    pub uid: String,
    pub generation: i64,
}

impl ClusterMeta {
    pub fn read(meta: &ObjectMeta) -> Result<Self> {
        let name = meta.name.clone().context("missing cluster name")?;
        static NAME: LazyLock<Regex> =
            LazyLock::new(|| Regex::new("^[a-z]([-a-z0-9]{0,46}[a-z0-9])?$").unwrap());
        ensure!(NAME.is_match(&name), "invalid RiffleCluster name");
        Ok(Self {
            name,
            namespace: meta
                .namespace
                .clone()
                .context("missing cluster namespace")?,
            uid: meta.uid.clone().context("missing cluster UID")?,
            generation: meta.generation.context("missing cluster generation")?,
        })
    }

    pub fn component_name(&self, component: Component) -> String {
        format!("{}-{}", self.name, component.name())
    }

    pub fn config_map_name(&self) -> String {
        format!("{}-config", self.name)
    }

    pub fn coordinator_names(&self, count: i32) -> Vec<String> {
        let set = self.component_name(Component::Coordinator);
        (0..count).map(|i| format!("{set}-{i}")).collect()
    }

    pub fn coordinator_endpoint(&self) -> String {
        let service = self.component_name(Component::Coordinator);
        format!("{service}:{COORDINATOR_PORT}")
    }

    pub fn endpoints(&self, count: i32) -> Vec<String> {
        self.coordinator_names(count)
            .iter()
            .map(|host| format!("{host}.{}:{COORDINATOR_PORT}", self.namespace))
            .collect()
    }

    pub fn coordinator_pod_hosts(&self, count: i32) -> Vec<String> {
        let service = self.component_name(Component::Coordinator);
        self.coordinator_names(count)
            .iter()
            .map(|host| format!("{host}.{service}"))
            .collect()
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Component {
    Coordinator,
    Worker,
}

impl Component {
    pub fn name(self) -> &'static str {
        match self {
            Self::Coordinator => "coordinator",
            Self::Worker => "worker",
        }
    }

    pub fn labels(self, cluster: &str) -> BTreeMap<String, String> {
        BTreeMap::from([
            ("app.kubernetes.io/instance".into(), cluster.into()),
            ("app.kubernetes.io/component".into(), self.name().into()),
        ])
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DesiredCluster {
    pub coordinator: CoordinatorSpec,
    pub worker: WorkerSpec,
}

impl DesiredCluster {
    pub fn validate(&self) -> Result<()> {
        let coordinator = &self.coordinator;
        ensure!(
            (1..=2).contains(&coordinator.replicas),
            "coordinator.replicas must be 1 or 2"
        );
        ensure!(
            coordinator.replicas == 1
                || coordinator.component.anti_affinity(Component::Coordinator) == "required",
            "two coordinators require podAntiAffinity: required"
        );
        coordinator
            .component
            .validate()
            .context("spec.coordinator")?;
        self.worker.component.validate().context("spec.worker")?;
        self.worker.validate()
    }
}

fn two() -> i32 {
    2
}

#[derive(Debug, Deserialize)]
pub struct CoordinatorSpec {
    #[serde(default = "two")]
    pub replicas: i32,
    #[serde(flatten)]
    pub component: ComponentSpec,
}

impl CoordinatorSpec {
    pub fn exclusive_tags(&self) -> Result<HashSet<String>> {
        let tags = self
            .component
            .config
            .get("exclusive_tags")
            .map(HashSet::<String>::deserialize)
            .transpose()
            .context("invalid coordinator.config.exclusive_tags")?
            .unwrap_or_default();
        ensure!(
            !tags.contains(""),
            "coordinator.config.exclusive_tags must not contain empty tags"
        );
        Ok(tags)
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ComponentSpec {
    pub image: String,
    #[serde(default)]
    pub node_selector: BTreeMap<String, String>,
    #[serde(default)]
    pub tolerations: Vec<Value>,
    pub pod_anti_affinity: Option<String>,
    #[serde(default)]
    pub topology_spread_constraints: Vec<Value>,
    #[serde(default)]
    pub resources: ComputeResources,
    #[serde(default)]
    pub config: Map<String, Value>,
}

impl ComponentSpec {
    pub fn anti_affinity(&self, component: Component) -> &str {
        self.pod_anti_affinity
            .as_deref()
            .unwrap_or(match component {
                Component::Coordinator => "required",
                Component::Worker => "disabled",
            })
    }

    pub fn protect(&self, keys: &[&str]) -> Result<()> {
        for key in keys {
            let nested = key.split_once('.').is_some_and(|(table, child)| {
                self.config
                    .get(table)
                    .is_some_and(|v| v.get(child).is_some())
            });
            ensure!(
                !self.config.contains_key(*key) && !nested,
                "config.{key} is protected by the operator"
            );
        }
        Ok(())
    }

    fn validate(&self) -> Result<()> {
        ensure!(
            !self.image.is_empty() && !self.image.contains(char::is_whitespace),
            "invalid image"
        );
        self.protect(&["grpc_port", "http_port"])?;
        self.resources.validate()?;
        Ok(())
    }
}
