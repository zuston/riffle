//! Render namespaced manifests. Ownership and all API writes live in the Kubernetes client.
mod configmap;
mod pod;
mod service;
mod statefulset;

use kube::api::ObjectMeta;
use std::collections::BTreeMap;

use crate::api::ClusterMeta;

pub use configmap::config_map;
pub use service::services;
pub use statefulset::{coordinator_set, worker_set, worker_set_name};

const WORKER_DATA_PATH: &str = "/data/riffle";

fn metadata(meta: &ClusterMeta, name: String, labels: BTreeMap<String, String>) -> ObjectMeta {
    ObjectMeta {
        name: Some(name),
        namespace: Some(meta.namespace.clone()),
        labels: Some(labels),
        ..Default::default()
    }
}
