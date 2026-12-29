use std::{fmt, str::FromStr, sync::LazyLock};

use anyhow::{Context, Result, ensure};
use bigdecimal::BigDecimal;
use chrono::TimeDelta;
use regex::Regex;
use serde::{Deserialize, Deserializer};

use super::{ComponentSpec, quantity::quantity};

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
