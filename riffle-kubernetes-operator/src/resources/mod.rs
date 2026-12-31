//! Shared metadata and Services. The Kubernetes client adds ownership before writing.
mod configmap;
mod statefulset;

use crate::api::{COORDINATOR_PORT, ClusterMeta, Component, WORKER_PORT};
use k8s_openapi::{
    api::core::v1::{Service, ServicePort, ServiceSpec},
    apimachinery::pkg::util::intstr::IntOrString,
};
use kube::api::ObjectMeta;
use std::collections::BTreeMap;

pub use configmap::config_map;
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

pub fn services(meta: &ClusterMeta, count: i32) -> Vec<Service> {
    let mut services = vec![
        service(meta, Component::Coordinator, None),
        service(meta, Component::Worker, None),
    ];
    // Spark needs an independent endpoint for each Coordinator, even with a headless Service.
    for pod in meta.coordinator_names(count) {
        services.push(service(meta, Component::Coordinator, Some(pod)));
    }
    services
}

fn service(meta: &ClusterMeta, component: Component, pod: Option<String>) -> Service {
    let labels = component.labels(&meta.name);
    let mut selector = labels.clone();
    let (name, cluster_ip) = match pod {
        Some(pod) => {
            selector.insert("statefulset.kubernetes.io/pod-name".into(), pod.clone());
            (pod, None)
        }
        None => (meta.component_name(component), Some("None".into())),
    };
    let port = match component {
        Component::Worker => WORKER_PORT,
        Component::Coordinator => COORDINATOR_PORT,
    };
    Service {
        metadata: metadata(meta, name, labels),
        spec: Some(ServiceSpec {
            cluster_ip,
            selector: Some(selector),
            ports: Some(vec![ServicePort {
                name: Some("grpc".into()),
                port: i32::from(port),
                target_port: Some(IntOrString::String("grpc".into())),
                ..Default::default()
            }]),
            ..Default::default()
        }),
        ..Default::default()
    }
}
