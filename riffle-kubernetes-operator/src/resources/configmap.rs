use anyhow::{Context, Result};
use k8s_openapi::api::core::v1::ConfigMap;
use serde_json::{Value, json};
use std::collections::BTreeMap;

use crate::api::{
    COORDINATOR_HTTP_PORT, COORDINATOR_PORT, ClusterMeta, DesiredCluster, Storage, URPC_PORT,
    WORKER_HTTP_PORT, WORKER_PORT,
};

fn merge(default: &mut Value, value: &Value) {
    if let (Some(table), Some(overrides)) = (default.as_object_mut(), value.as_object()) {
        for (key, child) in overrides {
            merge(table.entry(key).or_insert(Value::Null), child);
        }
    } else {
        *default = value.clone();
    }
}

pub fn config_map(meta: &ClusterMeta, spec: &DesiredCluster) -> Result<ConfigMap> {
    let mut coordinator =
        json!({"grpc_port": COORDINATOR_PORT, "http_port": COORDINATOR_HTTP_PORT});
    merge(&mut coordinator, &json!(spec.coordinator.component.config));

    let worker = &spec.worker;
    let quorum: Vec<_> = meta
        .coordinator_pod_hosts(spec.coordinator.replicas)
        .into_iter()
        .map(|host| format!("{host}:{COORDINATOR_PORT}"))
        .collect();
    let mut config = json!({
        "store_type": worker.storage,
        "grpc_port": WORKER_PORT, "urpc_port": URPC_PORT, "http_port": WORKER_HTTP_PORT,
        "coordinator_quorum": quorum,
        "fallback_random_ports_enable": false,
        "initial_unhealthy_status_enable": true,
        "decommission_auto_shutdown_enable": false,
        "conf_reload_enable": false,
        "urpc_config": {"get_index_rpc_version": "V2"},
        "memory_store": {"capacity": worker.store_capacity()?},
        "runtime_config": {
            "read_thread_num": 2, "localfile_write_thread_num": 2, "http_thread_num": 1,
            "default_thread_num": 2, "dispatch_thread_num": 1
        }
    });
    if worker.storage == Storage::MemoryLocalfile {
        config["localfile_store"] = json!({
            "data_paths": [super::WORKER_DATA_PATH],
            "write_concurrency_per_disk": 2,
            "direct_io_append_enable": false
        });
    }
    merge(&mut config, &json!(worker.component.config));
    let coordinator = toml::to_string(&coordinator).context("invalid Coordinator TOML")?;
    let worker = toml::to_string(&config).context("invalid Worker TOML")?;
    let labels = BTreeMap::from([
        ("app.kubernetes.io/instance".into(), meta.name.clone()),
        ("app.kubernetes.io/component".into(), "config".into()),
    ]);
    Ok(ConfigMap {
        metadata: super::metadata(meta, meta.config_map_name(), labels),
        data: Some(BTreeMap::from([
            ("coordinator.toml".into(), coordinator),
            ("worker.toml".into(), worker),
        ])),
        ..Default::default()
    })
}
