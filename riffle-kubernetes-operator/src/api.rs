//! RiffleCluster identity, desired configuration and validation.
use anyhow::{Context, Result, bail, ensure};
use bigdecimal::BigDecimal;
use chrono::TimeDelta;
use kube::api::ObjectMeta;
use regex::Regex;
use serde::{Deserialize, Deserializer};
use serde_json::{Map, Value};
use std::{
    collections::{BTreeMap, HashSet},
    fmt,
    str::FromStr,
    sync::LazyLock,
};

pub const REVISION: &str = "riffle.io/revision";
pub const COORDINATOR_PORT: u16 = 21000;
pub const COORDINATOR_HTTP_PORT: u16 = 20020;
pub const WORKER_PORT: u16 = 21100;
pub const WORKER_HTTP_PORT: u16 = 19998;
pub const URPC_PORT: u16 = 22200;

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

fn default_coordinator_replicas() -> i32 {
    2
}

#[derive(Debug, Deserialize)]
pub struct CoordinatorSpec {
    #[serde(default = "default_coordinator_replicas")]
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

    fn protect(&self, keys: &[&str]) -> Result<()> {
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

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WorkerSpec {
    pub replicas: i32,
    #[serde(default)]
    pub upgrade: UpgradeSettings,
    #[serde(default)]
    pub scale_down: DecommissionSettings,
    memory_capacity: Option<MemoryCapacity>,
    memory_capacity_ratio: Option<f64>,
    #[serde(default)]
    pub storage: Storage,
    pub ephemeral_volume: Option<EphemeralVolume>,
    #[serde(flatten)]
    pub component: ComponentSpec,
}

impl WorkerSpec {
    pub fn heartbeat_interval(&self) -> u64 {
        self.component
            .config
            .get("heartbeat_interval_seconds")
            .and_then(serde_json::Value::as_u64)
            .unwrap_or(2)
    }

    pub fn default_memory_request(&self) -> String {
        let Some(pool) = &self.memory_capacity else {
            return "256Mi".into();
        };
        format!("{}Mi", pool.mib + 128)
    }

    pub fn store_capacity(&self) -> Result<String> {
        if let Some(capacity) = &self.memory_capacity {
            ensure!(
                self.memory_capacity_ratio.is_none(),
                "memoryCapacity and memoryCapacityRatio are mutually exclusive"
            );
            return Ok(capacity.label.clone());
        }
        let ratio = self.memory_capacity_ratio.unwrap_or(0.7);
        ensure!(
            ratio > 0. && ratio < 1.,
            "memoryCapacityRatio must be between 0 and 1"
        );
        let resources = &self.component.resources;
        let budget = resources
            .limits
            .get("memory")
            .or_else(|| resources.requests.get("memory"));
        let bytes = quantity(budget.map_or("256Mi", String::as_str))?;
        ensure!(
            bytes <= i64::MAX,
            "Worker memory exceeds the signed 64-bit byte range"
        );
        let pool = (bytes * BigDecimal::from_str(&ratio.to_string())?).with_scale(0);
        ensure!(
            pool >= 1,
            "memoryCapacityRatio must allocate at least one byte"
        );
        Ok(pool.to_plain_string())
    }

    pub fn validate(&self) -> Result<()> {
        ensure!(
            (1..=1000).contains(&self.replicas),
            "worker.replicas must be between 1 and 1000"
        );
        let pool = quantity(&self.store_capacity()?)?;
        let resources = &self.component.resources;
        for (section, values) in [
            ("requests", &resources.requests),
            ("limits", &resources.limits),
        ] {
            if let Some(memory) = values.get("memory") {
                ensure!(
                    quantity(memory)? > pool,
                    "resources.{section}.memory must exceed memoryCapacity"
                );
            }
        }
        self.component.protect(&[
            "initial_unhealthy_status_enable",
            "decommission_auto_shutdown_enable",
            "urpc_port",
            "coordinator_quorum",
            "store_type",
            "memory_store.capacity",
            "localfile_store.data_paths",
            "localfile_store.launch_purge_enable",
            "fallback_random_ports_enable",
            "conf_reload_enable",
            "config_path",
        ])?;
        let config = &self.component.config;
        if let Some(seconds) = config.get("heartbeat_interval_seconds") {
            u32::deserialize(seconds)
                .context("invalid worker.config.heartbeat_interval_seconds")?;
        }
        for key in [
            "memory_store",
            "localfile_store",
            "runtime_config",
            "urpc_config",
        ] {
            ensure!(
                config.get(key).is_none_or(|v| v.is_object()),
                "config.{key} must be a table"
            );
        }
        ensure!(
            self.storage == Storage::MemoryLocalfile
                || (self.ephemeral_volume.is_none() && !config.contains_key("localfile_store")),
            "ephemeralVolume and localfile_store require MEMORY_LOCALFILE storage"
        );
        if let Some(volume) = &self.ephemeral_volume {
            static STORAGE_CLASS: LazyLock<Regex> = LazyLock::new(|| {
                Regex::new(r"^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$")
                    .unwrap()
            });
            ensure!(
                volume.storage_class_name.len() <= 253
                    && STORAGE_CLASS.is_match(&volume.storage_class_name),
                "invalid worker.ephemeralVolume.storageClassName"
            );
            ensure!(
                quantity(&volume.size).context("invalid worker.ephemeralVolume.size")? > 0,
                "worker.ephemeralVolume.size must be positive"
            );
        }
        Ok(())
    }
}

#[derive(Debug, Deserialize)]
#[serde(try_from = "String")]
struct MemoryCapacity {
    label: String,
    mib: u64,
}

impl TryFrom<String> for MemoryCapacity {
    type Error = anyhow::Error;

    fn try_from(label: String) -> Result<Self> {
        static CAPACITY: LazyLock<Regex> =
            LazyLock::new(|| Regex::new("^([1-9][0-9]{0,4})([MG])$").unwrap());
        let parts = CAPACITY
            .captures(&label)
            .context("invalid memoryCapacity")?;
        let count = parts[1].parse::<u64>()?;
        let mib = if &parts[2] == "G" {
            count * 1024
        } else {
            count
        };
        Ok(Self { label, mib })
    }
}

#[derive(Debug, Default, PartialEq, Eq, Deserialize, serde::Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum Storage {
    Memory,
    #[default]
    MemoryLocalfile,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct EphemeralVolume {
    pub storage_class_name: String,
    pub size: String,
}

#[derive(Debug, Clone)]
pub struct Period {
    pub duration: TimeDelta,
    label: String,
}

impl fmt::Display for Period {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.label)
    }
}

impl<'de> Deserialize<'de> for Period {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        use serde::de::Error;
        let raw = String::deserialize(d)?;
        let index = raw.bytes().take_while(u8::is_ascii_digit).count();
        if !(1..=8).contains(&index) || raw.starts_with('0') {
            return Err(D::Error::custom("expected positive duration"));
        }
        let value = raw[..index].parse::<i64>().map_err(D::Error::custom)?;
        let unit = match &raw[index..] {
            "ms" => 1,
            "s" => 1000,
            "min" => 60000,
            "h" => 3600000,
            "d" => 86400000,
            _ => return Err(D::Error::custom("invalid duration unit")),
        };
        Ok(Self {
            duration: TimeDelta::milliseconds(value * unit),
            label: raw,
        })
    }
}

#[derive(Default, Debug, Deserialize)]
pub enum UpgradeStrategy {
    #[default]
    BlueGreen,
}

#[derive(Debug, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct UpgradeSettings {
    #[serde(rename = "strategy")]
    _strategy: UpgradeStrategy,
    pub startup_timeout: Period,
    #[serde(flatten)]
    pub decommission: DecommissionSettings,
}

impl Default for UpgradeSettings {
    fn default() -> Self {
        Self {
            _strategy: UpgradeStrategy::BlueGreen,
            startup_timeout: Period {
                duration: TimeDelta::minutes(30),
                label: "30min".into(),
            },
            decommission: DecommissionSettings::default(),
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct DecommissionSettings {
    #[serde(rename = "decommissionTimeout")]
    pub timeout: Period,
    #[serde(rename = "decommissionStablePeriod")]
    pub stable_period: Period,
}

impl Default for DecommissionSettings {
    fn default() -> Self {
        Self {
            timeout: Period {
                duration: TimeDelta::days(1),
                label: "1d".into(),
            },
            stable_period: Period {
                duration: TimeDelta::minutes(1),
                label: "1min".into(),
            },
        }
    }
}

// Keep Kubernetes quantities intact for manifests and compare exact decimal values locally.
static QUANTITY: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^\+?([0-9]+(?:\.[0-9]*)?|\.[0-9]+)([KMGTPE]i|[numkMGTPE]|[eE][+-]?[0-9]+)?$")
        .unwrap()
});

fn quantity(raw: &str) -> Result<BigDecimal> {
    ensure!(raw.len() <= 64, "quantity is too long");
    let Some(parts) = QUANTITY.captures(raw) else {
        bail!("invalid Kubernetes quantity {raw}")
    };
    let number = BigDecimal::from_str(&parts[1])?;
    let unit = parts.get(2).map_or("", |v| v.as_str());
    if let Some(prefix) = unit.strip_suffix('i') {
        let power = "KMGTPE".find(prefix).unwrap() + 1;
        return Ok(number * BigDecimal::from(1_u64 << (10 * power)));
    }
    let exponent = match unit {
        "n" => -9,
        "u" => -6,
        "m" => -3,
        "" => 0,
        "k" => 3,
        "M" => 6,
        "G" => 9,
        "T" => 12,
        "P" => 15,
        "E" => 18,
        _ => unit[1..].parse::<i64>()?,
    };
    ensure!(
        (-1000..=1000).contains(&exponent),
        "invalid quantity exponent"
    );
    Ok(number * BigDecimal::new(1.into(), -exponent))
}

type Amounts = BTreeMap<String, String>;

fn amounts<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Amounts, D::Error> {
    use serde::de::Error;
    BTreeMap::<String, Value>::deserialize(d)?
        .into_iter()
        .map(|(key, v)| {
            let value = match v {
                Value::Number(n) if n.is_u64() => n.to_string(),
                Value::String(s) => s,
                _ => {
                    return Err(D::Error::custom(
                        "expected integer or string resource quantity",
                    ));
                }
            };
            let minimum = match key.as_str() {
                "cpu" => BigDecimal::new(1.into(), 3),
                "memory" => BigDecimal::from(1),
                _ => {
                    return Err(D::Error::custom(
                        "only cpu and memory resources are supported",
                    ));
                }
            };
            if quantity(&value).map_err(D::Error::custom)? < minimum {
                return Err(D::Error::custom(format!(
                    "{key} must be at least {minimum}"
                )));
            }
            Ok((key, value))
        })
        .collect()
}

#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ComputeResources {
    #[serde(deserialize_with = "amounts")]
    pub requests: Amounts,
    #[serde(deserialize_with = "amounts")]
    pub limits: Amounts,
}

impl ComputeResources {
    pub fn validate(&self) -> Result<()> {
        for (key, request) in &self.requests {
            if let Some(limit) = self.limits.get(key) {
                ensure!(
                    quantity(request)? <= quantity(limit)?,
                    "requests.{key} must not exceed limits.{key}"
                );
            }
        }
        Ok(())
    }

    pub fn effective_requests(&self, memory: String) -> Amounts {
        let mut result = BTreeMap::from([("cpu".into(), "100m".into()), ("memory".into(), memory)]);
        result.extend(self.limits.clone());
        result.extend(self.requests.clone());
        result
    }
}
