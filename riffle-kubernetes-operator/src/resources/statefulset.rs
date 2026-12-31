//! StatefulSet manifests and their Pod templates.
use crate::api::{
    COORDINATOR_HTTP_PORT, COORDINATOR_PORT, ClusterMeta, Component, ComponentSpec, DesiredCluster,
    REVISION, Storage, URPC_PORT, WORKER_HTTP_PORT, WORKER_PORT, WorkerSpec,
};
use anyhow::{Result, ensure};
use k8s_openapi::{
    api::{
        apps::v1::{StatefulSet, StatefulSetSpec, StatefulSetUpdateStrategy},
        core::v1::{PodSpec, PodTemplateSpec},
    },
    apimachinery::pkg::apis::meta::v1::LabelSelector,
};
use kube::api::ObjectMeta;
use serde_json::{Value, json};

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
                spec: Some(pod_template(meta, spec, component)?),
            },
            update_strategy,
            ..Default::default()
        },
        ..Default::default()
    })
}

const WAIT_FOR_COORDINATORS: &str = r#"while true; do
    ready=true
    for host in "$@"; do
        timeout 3 bash -c ': >/dev/tcp/$1/$0' "$0" "$host" || ready=false
    done
    if "$ready"; then exit 0; fi
    sleep 2
done
"#;

fn security() -> Value {
    json!({"allowPrivilegeEscalation": false, "capabilities": {"drop": ["ALL"]}})
}

fn pod_template(meta: &ClusterMeta, spec: &DesiredCluster, role: Component) -> Result<PodSpec> {
    let worker = role == Component::Worker;
    let (component, command, memory, grpc, http) = match role {
        Component::Worker => (
            &spec.worker.component,
            "riffle-server",
            spec.worker.default_memory_request(),
            WORKER_PORT,
            WORKER_HTTP_PORT,
        ),
        Component::Coordinator => (
            &spec.coordinator.component,
            "riffle-coordinator",
            "128Mi".into(),
            COORDINATOR_PORT,
            COORDINATOR_HTTP_PORT,
        ),
    };
    let resources = &component.resources;
    let mut requests = json!({"requests": resources.effective_requests(memory)});
    if !resources.limits.is_empty() {
        requests["limits"] = json!(resources.limits);
    }
    let mut ports = vec![
        json!({"name": "grpc", "containerPort": grpc}),
        json!({"name": "http", "containerPort": http}),
    ];
    if worker {
        ports.push(json!({"name": "urpc", "containerPort": URPC_PORT}));
    }
    let mut container = json!({
        "name": role.name(),
        "image": component.image,
        "imagePullPolicy": "IfNotPresent",
        "command": [command],
        "args": ["--config", format!("/etc/riffle/{}.toml", role.name())],
        "securityContext": security(),
        "resources": requests,
        "ports": ports,
        "readinessProbe": {"tcpSocket": {"port": "grpc"}, "periodSeconds": 3}
    });
    let mut pod = json!({
        "automountServiceAccountToken": false,
        "securityContext": {
            "runAsNonRoot": true,
            "runAsUser": 65532,
            "runAsGroup": 65532,
            "fsGroup": 65532,
            "seccompProfile": {"type": "RuntimeDefault"}
        }
    });
    let mut volumes =
        vec![json!({"name": "config", "configMap": {"name": meta.config_map_name()}})];
    let mut mounts = vec![json!({"name": "config", "mountPath": "/etc/riffle", "readOnly": true})];
    if worker {
        let mut wait = vec![
            "bash".into(),
            "-c".into(),
            WAIT_FOR_COORDINATORS.into(),
            COORDINATOR_PORT.to_string(),
        ];
        wait.extend(meta.coordinator_pod_hosts(spec.coordinator.replicas));
        pod["initContainers"] = json!([{
            "name": "wait-for-coordinator",
            "image": component.image,
            "imagePullPolicy": "IfNotPresent",
            "securityContext": security(),
            "command": wait
        }]);
        container["env"] = json!([
            {"name": "WORKER_IP", "valueFrom": {"fieldRef": {"apiVersion": "v1", "fieldPath": "status.podIP"}}},
            {"name": "GRPC_PARALLELISM", "value": "2"}
        ]);
        if spec.worker.storage == Storage::MemoryLocalfile {
            volumes.push(data_volume(&spec.worker));
            mounts.push(json!({"name": "data", "mountPath": super::WORKER_DATA_PATH}));
        }
    } else {
        container["lifecycle"] = json!({"preStop": {"sleep": {"seconds": 8}}});
    }
    container["volumeMounts"] = Value::Array(mounts);
    pod["volumes"] = Value::Array(volumes);
    pod["containers"] = json!([container]);
    scheduling(&mut pod, component, role, &meta.name)?;
    Ok(serde_json::from_value(pod)?)
}

fn scheduling(pod: &mut Value, spec: &ComponentSpec, role: Component, name: &str) -> Result<()> {
    if !spec.node_selector.is_empty() {
        pod["nodeSelector"] = json!(spec.node_selector);
    }
    if !spec.tolerations.is_empty() {
        pod["tolerations"] = json!(spec.tolerations);
    }
    let selector = json!({"matchLabels": role.labels(name)});
    let term = json!({"topologyKey": "kubernetes.io/hostname", "labelSelector": selector});
    let anti_affinity = match spec.anti_affinity(role) {
        "required" => Some(json!({"requiredDuringSchedulingIgnoredDuringExecution": [term]})),
        "preferred" => Some(json!({
            "preferredDuringSchedulingIgnoredDuringExecution": [{"weight": 100, "podAffinityTerm": term}]
        })),
        "disabled" => None,
        _ => anyhow::bail!("invalid podAntiAffinity"),
    };
    if let Some(rule) = anti_affinity {
        pod["affinity"] = json!({"podAntiAffinity": rule});
    }
    if !spec.topology_spread_constraints.is_empty() {
        let mut rules = spec.topology_spread_constraints.clone();
        for rule in &mut rules {
            ensure!(rule.is_object(), "invalid topology spread constraint");
            rule["labelSelector"] = selector.clone();
            rule["nodeTaintsPolicy"] = json!("Honor");
        }
        pod["topologySpreadConstraints"] = Value::Array(rules);
    }
    Ok(())
}

fn data_volume(worker: &WorkerSpec) -> Value {
    let Some(volume) = &worker.ephemeral_volume else {
        return json!({"name": "data", "emptyDir": {}});
    };
    json!({
        "name": "data",
        "ephemeral": {
            "volumeClaimTemplate": {
                "spec": {
                    "accessModes": ["ReadWriteOnce"],
                    "storageClassName": volume.storage_class_name,
                    "resources": {"requests": {"storage": volume.size}}
                }
            }
        }
    })
}
