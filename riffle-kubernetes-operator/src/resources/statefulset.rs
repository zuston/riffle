use anyhow::Result;
use k8s_openapi::{
    api::{
        apps::v1::{StatefulSet, StatefulSetSpec, StatefulSetUpdateStrategy},
        core::v1::PodTemplateSpec,
    },
    apimachinery::pkg::apis::meta::v1::LabelSelector,
};
use kube::api::ObjectMeta;

use crate::api::{ClusterMeta, Component, DesiredCluster, REVISION};

pub fn worker_set_name(cluster: &str, number: u32) -> String {
    match number {
        1 => format!("{cluster}-worker"),
        _ => format!("{cluster}-worker-r{number}"),
    }
}

pub fn coordinator_set(meta: &ClusterMeta, spec: &DesiredCluster) -> Result<StatefulSet> {
    stateful_set(meta, spec, Component::Coordinator, None)
}

pub fn worker_set(meta: &ClusterMeta, spec: &DesiredCluster, revision: u32) -> Result<StatefulSet> {
    stateful_set(meta, spec, Component::Worker, Some(revision))
}

fn stateful_set(
    meta: &ClusterMeta,
    spec: &DesiredCluster,
    component: Component,
    revision: Option<u32>,
) -> Result<StatefulSet> {
    let service = meta.component_name(component);
    let name = match revision {
        Some(number) => worker_set_name(&meta.name, number),
        None => service.clone(),
    };
    let mut labels = component.labels(&meta.name);
    let replicas = match component {
        Component::Coordinator => spec.coordinator.replicas,
        Component::Worker => spec.worker.replicas,
    };
    let update_strategy = revision.map(|number| {
        labels.insert(REVISION.into(), number.to_string());
        StatefulSetUpdateStrategy {
            type_: Some("OnDelete".into()),
            ..Default::default()
        }
    });

    Ok(StatefulSet {
        metadata: super::metadata(meta, name, labels.clone()),
        spec: StatefulSetSpec {
            service_name: Some(service),
            replicas: Some(replicas),
            pod_management_policy: Some("Parallel".into()),
            selector: LabelSelector {
                match_labels: Some(labels.clone()),
                ..Default::default()
            },
            template: PodTemplateSpec {
                metadata: Some(ObjectMeta {
                    labels: Some(labels),
                    ..Default::default()
                }),
                spec: Some(super::pod::template(meta, spec, component)?),
            },
            update_strategy,
            ..Default::default()
        },
        ..Default::default()
    })
}
