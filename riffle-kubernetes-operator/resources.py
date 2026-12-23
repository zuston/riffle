"""Render the resources for one namespaced RiffleCluster."""

import hashlib
import json
import tomllib
from collections.abc import Iterator
from textwrap import dedent
from typing import Literal

import tomli_w
from lightkube.generic_resource import GenericNamespacedResource, create_namespaced_resource
from lightkube.models import apps_v1 as apps
from lightkube.models import core_v1 as core
from lightkube.models.meta_v1 import LabelSelector, ObjectMeta
from lightkube.resources.apps_v1 import ControllerRevision, StatefulSet
from lightkube.resources.core_v1 import ConfigMap, Service

from models import (
    ClusterMetadata,
    ClusterSpec,
    ComponentSpec,
    EphemeralDisk,
    NativeConfig,
    PodMonitorSpec,
    WorkerSpec,
    quantity_value,
)

PodMonitor = create_namespaced_resource("monitoring.coreos.com", "v1", "PodMonitor", "podmonitors")
type ManagedResource = (
    ConfigMap | Service | StatefulSet | ControllerRevision | GenericNamespacedResource
)
type Component = Literal["worker", "coordinator"]

COORDINATOR_PORT = 21000
COORDINATOR_HTTP_PORT = 20020
WORKER_PORT = 21100
HTTP_PORT = 19998
URPC_PORT = 22200
REVISION = "riffle.io/revision"
SPEC_HASH = "riffle.io/spec-hash"


def coordinator_hosts(name: str, replicas: int) -> list[str]:
    return [f"{name}-coordinator-{ordinal}" for ordinal in range(replicas)]


def coordinator_endpoints(meta: ClusterMetadata, replicas: int) -> list[str]:
    return [
        f"{host}.{meta.namespace}:{COORDINATOR_PORT}"
        for host in coordinator_hosts(meta.name, replicas)
    ]


def coordinator_pod_hosts(name: str, replicas: int) -> list[str]:
    # Use the StatefulSet's governing headless Service for sequential Worker
    # heartbeats. Only Ready Pods appear in DNS. A Service VIP can still route
    # a reconnect to its last terminating backend, blocking the other peer.
    return [f"{host}.{name}-coordinator" for host in coordinator_hosts(name, replicas)]


def data_paths(worker: WorkerSpec) -> list[str]:
    if worker.storage == "MEMORY":
        return []
    if worker.disks is None:
        return ["/data/riffle"]
    return [f"/data/riffle-{i}" for i in range(len(worker.disks))]


def render_config(defaults: NativeConfig, overrides: NativeConfig) -> str:
    """Merge nested tables into a fresh template. Scalars and arrays replace defaults."""

    def merge(table: NativeConfig, values: NativeConfig) -> None:
        for key, value in values.items():
            existing = table.get(key)
            if isinstance(existing, dict) and isinstance(value, dict):
                merge(existing, value)
            else:
                table[key] = value

    merge(defaults, overrides)
    return tomli_w.dumps(defaults)


def worker_config(meta: ClusterMetadata, spec: ClusterSpec) -> str:
    worker = spec.worker
    config: NativeConfig = {
        "store_type": worker.storage,
        "grpc_port": WORKER_PORT,
        "urpc_port": URPC_PORT,
        "http_port": HTTP_PORT,
        "coordinator_quorum": [
            f"{host}:{COORDINATOR_PORT}"
            for host in coordinator_pod_hosts(meta.name, spec.coordinator.replicas)
        ],
        "fallback_random_ports_enable": False,
        "initial_unhealthy_status_enable": True,
        "decommission_auto_shutdown_enable": False,
        "conf_reload_enable": False,
        "urpc_config": {"get_index_rpc_version": "V2"},
        "memory_store": {"capacity": worker.store_capacity},
        "runtime_config": {
            "read_thread_num": 2,
            "localfile_write_thread_num": 2,
            "http_thread_num": 1,
            "default_thread_num": 2,
            "dispatch_thread_num": 1,
        },
    }
    if worker.storage == "MEMORY_LOCALFILE":
        config["localfile_store"] = {
            "data_paths": [*data_paths(worker)],
            "min_number_of_available_disks": 1,
            "write_concurrency_per_disk": 2,
            "direct_io_append_enable": False,
        }
    return render_config(config, worker.config)


def coordinator_config(spec: ClusterSpec) -> str:
    return render_config(
        {"grpc_port": COORDINATOR_PORT, "http_port": COORDINATOR_HTTP_PORT}, spec.coordinator.config
    )


def config_name(template: core.PodTemplateSpec) -> str | None:
    assert template.spec
    return next(
        (
            v.configMap.name
            for v in template.spec.volumes or []
            if v.name == "config" and v.configMap
        ),
        None,
    )


def runtime_hash(template: core.PodTemplateSpec, config: str | None = None) -> str:
    """Compare effective Pod settings, ignoring Kubernetes defaults and quantity formatting."""
    pod = template.spec
    assert pod is not None
    container = pod.containers[0]
    compute = container.resources
    disks = []
    for volume in pod.volumes or []:
        if volume.hostPath:
            disks.append({"path": volume.hostPath.path})
        elif volume.ephemeral and volume.ephemeral.volumeClaimTemplate:
            claim = volume.ephemeral.volumeClaimTemplate.spec
            assert claim.resources and claim.resources.requests
            disks.append(
                {
                    "class": claim.storageClassName,
                    "bytes": str(quantity_value(claim.resources.requests["storage"]).normalize()),
                }
            )
    # Kubernetes normalizes e.g. 1000m to 1. Compare quantities by value.
    runtime = {
        "image": container.image,
        # A Worker revision is allocated before its ConfigMap name is known.
        # Coordinator templates already reference a content-addressed ConfigMap.
        "config": tomllib.loads(config) if config is not None else config_name(template),
        "disks": disks,
        "resources": {
            section: {k: str(quantity_value(v).normalize()) for k, v in amounts.items()}
            for section, amounts in (compute.to_dict() if compute else {}).items()
            if amounts and section in ("limits", "requests")
        },
        "nodeSelector": pod.nodeSelector,
        "tolerations": [t.to_dict() for t in pod.tolerations or []],
        "affinity": pod.affinity.to_dict() if pod.affinity else None,
        "spread": [s.to_dict() for s in pod.topologySpreadConstraints or []],
    }
    return hashlib.sha256(json.dumps(runtime, sort_keys=True).encode()).hexdigest()


def labels(name: str, component: str) -> dict[str, str]:
    return {"app.kubernetes.io/instance": name, "app.kubernetes.io/component": component}


def pod_monitor(meta: ClusterMetadata, settings: PodMonitorSpec) -> GenericNamespacedResource:
    # Select the cluster, never a particular revision. Draining Pods still serve existing apps.
    return PodMonitor(
        metadata=ObjectMeta(
            name=f"{meta.name}-monitor", namespace=meta.namespace, labels=settings.labels
        ),
        spec={
            "selector": {
                "matchLabels": {"app.kubernetes.io/instance": meta.name},
                "matchExpressions": [
                    {
                        "key": "app.kubernetes.io/component",
                        "operator": "In",
                        "values": ["worker", "coordinator"],
                    }
                ],
            },
            "podMetricsEndpoints": [
                {
                    "port": "http",
                    "path": "/metrics",
                    "interval": settings.interval,
                    "relabelings": [
                        {"targetLabel": "riffle_cluster", "replacement": meta.name},
                        {"targetLabel": "managed_by", "replacement": "riffle-operator"},
                        {
                            "sourceLabels": [
                                "__meta_kubernetes_pod_label_app_kubernetes_io_component"
                            ],
                            "targetLabel": "riffle_role",
                        },
                        {
                            "sourceLabels": ["__meta_kubernetes_pod_label_riffle_io_revision"],
                            "regex": "(.+)",
                            "targetLabel": "revision",
                        },
                    ],
                }
            ],
        },
    )


def field_env(name: str, field: str) -> core.EnvVar:
    ref = core.ObjectFieldSelector(apiVersion="v1", fieldPath=field)
    return core.EnvVar(name=name, valueFrom=core.EnvVarSource(fieldRef=ref))


def mount_worker_storage(pod: core.PodSpec, worker: WorkerSpec) -> None:
    container = pod.containers[0]
    mounts = container.volumeMounts
    volumes = pod.volumes
    assert mounts is not None and volumes is not None
    paths = data_paths(worker)
    if not paths:
        return
    if worker.disks is None:
        mounts.append(core.VolumeMount(name="data", mountPath=paths[0]))
        volumes.append(core.Volume(name="data", emptyDir=core.EmptyDirVolumeSource()))
        return

    subdir = "$(POD_NAME)-$(POD_UID)"
    roots: list[core.VolumeMount] = []
    for i, disk in enumerate(worker.disks):
        name = f"data-{i}"
        if isinstance(disk, EphemeralDisk):
            # Each Pod owns its own claim, even when a StatefulSet reuses the Pod name.
            claim = core.PersistentVolumeClaimSpec(
                accessModes=["ReadWriteOnce"],
                storageClassName=disk.storage_class_name,
                resources=core.VolumeResourceRequirements(requests={"storage": disk.size}),
            )
            source = core.EphemeralVolumeSource(
                volumeClaimTemplate=core.PersistentVolumeClaimTemplate(spec=claim)
            )
            volumes.append(core.Volume(name=name, ephemeral=source))
            mounts.append(core.VolumeMount(name=name, mountPath=paths[i]))
        else:
            host = core.HostPathVolumeSource(path=disk.path, type="Directory")
            volumes.append(core.Volume(name=name, hostPath=host))
            roots.append(core.VolumeMount(name=name, mountPath=paths[i]))
            mounts.append(core.VolumeMount(name=name, mountPath=paths[i], subPathExpr=subdir))

    if not roots:
        return

    identity = [field_env("POD_NAME", "metadata.name"), field_env("POD_UID", "metadata.uid")]
    assert container.env is not None and pod.initContainers is not None
    container.env.extend(identity)
    # Prepare a private subdirectory as the Worker UID. Never chown or purge the roots.
    pod.initContainers.append(
        core.Container(
            name="prepare-disks",
            image=container.image,
            imagePullPolicy=container.imagePullPolicy,
            securityContext=container.securityContext,
            volumeMounts=roots,
            env=identity,
            command=[
                "bash",
                "-ec",
                dedent("""\
            umask 077
            for root in "$@"; do
                dir="$root/$0"
                test ! -L "$dir"
                mkdir -p -- "$dir"
                test -w "$dir"
            done
        """),
                subdir,
                *(mount.mountPath for mount in roots),
            ],
        )
    )


def apply_scheduling(pod: core.PodSpec, component: ComponentSpec, selector: LabelSelector) -> None:
    """Keep placement rules local to the cluster, component and Pod namespace."""
    if component.node_selector:
        pod.nodeSelector = component.node_selector
    if component.tolerations:
        pod.tolerations = [
            core.Toleration(
                key=t.key or None,
                operator=t.operator,
                value=t.value or None,
                effect=t.effect or None,
                tolerationSeconds=t.toleration_seconds,
            )
            for t in component.tolerations
        ]
    if component.pod_anti_affinity != "disabled":
        term = core.PodAffinityTerm(topologyKey="kubernetes.io/hostname", labelSelector=selector)
        if component.pod_anti_affinity == "required":
            anti = core.PodAntiAffinity(requiredDuringSchedulingIgnoredDuringExecution=[term])
        else:
            preferred = core.WeightedPodAffinityTerm(weight=100, podAffinityTerm=term)
            anti = core.PodAntiAffinity(preferredDuringSchedulingIgnoredDuringExecution=[preferred])
        pod.affinity = core.Affinity(podAntiAffinity=anti)
    if component.topology_spread_constraints:
        pod.topologySpreadConstraints = [
            core.TopologySpreadConstraint(
                topologyKey=c.topology_key,
                maxSkew=c.max_skew,
                whenUnsatisfiable=c.when_unsatisfiable,
                minDomains=c.min_domains,
                labelSelector=selector,
                nodeTaintsPolicy="Honor",
            )
            for c in component.topology_spread_constraints
        ]


def pod_template(name: str, spec: ClusterSpec, component: Component) -> core.PodTemplateSpec:
    is_worker = component == "worker"
    ports = {"grpc": COORDINATOR_PORT, "http": COORDINATOR_HTTP_PORT}
    default_memory = "128Mi"
    if is_worker:
        ports = {"grpc": WORKER_PORT, "http": HTTP_PORT, "urpc": URPC_PORT}
        default_memory = spec.worker.default_memory_request

    component_spec = spec.worker if is_worker else spec.coordinator
    compute = component_spec.resources
    # Mirror Kubernetes per resource: a limit implies a matching request unless specified.
    requests = {"cpu": "100m", "memory": default_memory, **compute.limits, **compute.requests}
    container = core.Container(
        name=component,
        image=component_spec.image,
        imagePullPolicy="IfNotPresent",
        command=["riffle-server" if is_worker else "riffle-coordinator"],
        args=["--config", f"/etc/riffle/{component}.toml"],
        volumeMounts=[core.VolumeMount(name="config", mountPath="/etc/riffle", readOnly=True)],
        ports=[core.ContainerPort(name=key, containerPort=port) for key, port in ports.items()],
        readinessProbe=core.Probe(tcpSocket=core.TCPSocketAction(port="grpc"), periodSeconds=3),
        securityContext=core.SecurityContext(
            allowPrivilegeEscalation=False, capabilities=core.Capabilities(drop=["ALL"])
        ),
        resources=core.ResourceRequirements(requests=requests, limits=compute.limits or None),
    )
    if not is_worker:
        # Allow stale Pod DNS records to expire before closing live channels.
        container.lifecycle = core.Lifecycle(
            preStop=core.LifecycleHandler(sleep=core.SleepAction(seconds=8))
        )
    pod = core.PodSpec(
        automountServiceAccountToken=False,
        securityContext=core.PodSecurityContext(
            runAsNonRoot=True,
            runAsUser=65532,
            runAsGroup=65532,
            fsGroup=65532,
            seccompProfile=core.SeccompProfile(type="RuntimeDefault"),
        ),
        containers=[container],
        volumes=[
            core.Volume(name="config", configMap=core.ConfigMapVolumeSource(name=f"{name}-config"))
        ],
    )
    apply_scheduling(pod, component_spec, LabelSelector(matchLabels=labels(name, component)))
    if is_worker:
        container.env = [
            field_env("WORKER_IP", "status.podIP"),
            core.EnvVar(name="GRPC_PARALLELISM", value="2"),
        ]
        # The server keeps only connections established during startup. Check the
        # entire quorum in one pass, including on replacement Worker Pods.
        pod.initContainers = [
            core.Container(
                name="wait-for-coordinator",
                image=container.image,
                imagePullPolicy=container.imagePullPolicy,
                securityContext=container.securityContext,
                command=[
                    "bash",
                    "-c",
                    dedent("""\
                        while true; do
                            ready=true
                            for host in "$@"; do
                                timeout 3 bash -c ': >/dev/tcp/$1/$0' "$0" "$host" || ready=false
                            done
                            if "$ready"; then exit 0; fi
                            sleep 2
                        done
                    """),
                    str(COORDINATOR_PORT),
                    *coordinator_pod_hosts(name, spec.coordinator.replicas),
                ],
            )
        ]
        mount_worker_storage(pod, spec.worker)
    return core.PodTemplateSpec(metadata=ObjectMeta(labels=labels(name, component)), spec=pod)


def resources(
    meta: ClusterMetadata,
    spec: ClusterSpec,
    revision: int = 1,
    *,
    legacy_coordinator: bool = False,
    legacy_target: bool = False,
) -> Iterator[ManagedResource]:
    """Render in dependency order. The controller waits for the coordinator before workers."""
    name = meta.name

    def metadata(component: str) -> ObjectMeta:
        return ObjectMeta(
            name=f"{name}-{component}", namespace=meta.namespace, labels=labels(name, component)
        )

    template = pod_template(name, spec, "worker")
    config = worker_config(meta, spec)
    digest = runtime_hash(template, config)
    yield ControllerRevision(
        metadata=ObjectMeta(
            name=f"{name}-worker-r{revision}",
            namespace=meta.namespace,
            labels=labels(name, "worker-history"),
            annotations={SPEC_HASH: digest},
        ),
        revision=revision,
        data={
            "worker": spec.worker.model_dump(
                by_alias=True,
                exclude_none=True,
                exclude_unset=True,
                exclude={"replicas", "upgrade", "revision_history_limit"},
            )
        },
    )
    if not legacy_target:
        config_meta = metadata("worker-config")
        config_meta.name = f"{name}-worker-config-r{revision}"
        config_meta.annotations = {SPEC_HASH: digest}
        config_meta.labels = {**labels(name, "worker-config"), REVISION: str(revision)}
        yield ConfigMap(metadata=config_meta, data={"worker.toml": config}, immutable=True)
        assert template.spec and template.spec.volumes and template.spec.volumes[0].configMap
        template.spec.volumes[0].configMap.name = config_meta.name

    coordinator = pod_template(name, spec, "coordinator")
    if not legacy_coordinator:
        toml = coordinator_config(spec)
        checksum = hashlib.sha256(
            json.dumps(tomllib.loads(toml), sort_keys=True).encode()
        ).hexdigest()
        config_meta = metadata("coordinator-config")
        config_meta.name = f"{name}-coordinator-config-{checksum[:16]}"
        config_meta.annotations = {SPEC_HASH: checksum}
        yield ConfigMap(metadata=config_meta, data={"coordinator.toml": toml}, immutable=True)
        assert (
            coordinator.spec and coordinator.spec.volumes and coordinator.spec.volumes[0].configMap
        )
        coordinator.spec.volumes[0].configMap.name = config_meta.name
    for component, port in (("coordinator", COORDINATOR_PORT), ("worker", WORKER_PORT)):
        yield Service(
            metadata=metadata(component),
            spec=core.ServiceSpec(
                selector=labels(name, component),
                ports=[core.ServicePort(name="grpc", port=port, targetPort="grpc")],
                clusterIP="None",
            ),
        )

    # Give each ordinal its own ClusterIP, stable even while the Pod has no
    # endpoints. A shared load balancer could send both heartbeats to one Pod.
    for host in coordinator_hosts(name, spec.coordinator.replicas):
        selector = labels(name, "coordinator")
        yield Service(
            metadata=ObjectMeta(name=host, namespace=meta.namespace, labels=selector),
            spec=core.ServiceSpec(
                selector={**selector, "statefulset.kubernetes.io/pod-name": host},
                ports=[core.ServicePort(name="grpc", port=COORDINATOR_PORT, targetPort="grpc")],
            ),
        )
    yield StatefulSet(
        metadata=metadata("coordinator"),
        spec=apps.StatefulSetSpec(
            serviceName=f"{name}-coordinator",
            replicas=spec.coordinator.replicas,
            podManagementPolicy="Parallel",
            selector=LabelSelector(matchLabels=labels(name, "coordinator")),
            updateStrategy=apps.StatefulSetUpdateStrategy(
                type="RollingUpdate",
                rollingUpdate=apps.RollingUpdateStatefulSetStrategy(partition=0),
            ),
            template=coordinator,
        ),
    )
    worker_meta = metadata("worker")
    if revision > 1:
        worker_meta.name = f"{name}-worker-r{revision}"
    selector = {**labels(name, "worker"), REVISION: str(revision)}
    worker_meta.labels = selector
    worker_meta.annotations = {SPEC_HASH: digest}
    template.metadata = ObjectMeta(labels=selector)
    yield StatefulSet(
        metadata=worker_meta,
        spec=apps.StatefulSetSpec(
            serviceName=f"{name}-worker",
            replicas=spec.worker.replicas,
            podManagementPolicy="Parallel",
            selector=LabelSelector(matchLabels=selector),
            updateStrategy=apps.StatefulSetUpdateStrategy(type="OnDelete"),
            template=template,
        ),
    )
