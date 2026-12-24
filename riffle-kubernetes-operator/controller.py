"""Namespace-scoped RiffleCluster controller."""

import asyncio
import logging
import os
import tomllib
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from typing import Literal

import aiohttp
import grpc
import httpx2
import kopf
from google.protobuf.empty_pb2 import Empty
from lightkube import ApiError, AsyncClient
from lightkube.core.resource import NamespacedResource
from lightkube.generic_resource import create_namespaced_resource
from lightkube.models.meta_v1 import OwnerReference
from lightkube.resources.apps_v1 import ControllerRevision, Deployment, StatefulSet
from lightkube.resources.core_v1 import ConfigMap, Pod
from lightkube.types import CascadeType, PatchType
from pydantic import ValidationError

from decommission import (
    Blocked,
    Fleet,
    Peers,
    activate_workers,
    never_started,
    ready_fleet,
    worker_id,
)
from models import (
    ClusterCondition,
    ClusterMetadata,
    ClusterSpec,
    ClusterStatus,
    DecommissionSettings,
    HostPathDisk,
    PodMonitorSpec,
    WorkerVersions,
)
from resources import (
    COORDINATOR_PORT,
    REVISION,
    SPEC_HASH,
    ManagedResource,
    PodMonitor,
    config_name,
    coordinator_config,
    coordinator_endpoints,
    coordinator_pod_hosts,
    labels,
    pod_monitor,
    pod_template,
    resources,
    runtime_hash,
    worker_config,
)
from scale_down import (
    ScaleDown,
    ScaleFleet,
    advance_scale_down,
    plan_scale_down,
    scale_fleet,
)
from uniffle_pb2_grpc import CoordinatorServerStub
from upgrade import Progress, Revision, advance, plan_revision

GROUP, VERSION, PLURAL = "riffle.io", "v1alpha1", "riffleclusters"
FIELD_MANAGER = "riffle-operator"
Cluster = create_namespaced_resource(GROUP, VERSION, "RiffleCluster", PLURAL)


@kopf.on.startup()
async def startup(settings: kopf.OperatorSettings, memo: kopf.Memo, **_: object) -> None:
    logging.getLogger("httpx2").setLevel(logging.WARNING)
    logging.getLogger("aiohttp.access").setLevel(logging.WARNING)
    settings.scanning.disabled = True
    settings.posting.enabled = False
    settings.persistence.progress_storage = kopf.AnnotationsProgressStorage()
    memo["client"] = AsyncClient(field_manager=FIELD_MANAGER)


@kopf.on.cleanup()
async def cleanup(memo: kopf.Memo, **_: object) -> None:
    client: AsyncClient = memo["client"]
    await client.close()


async def get_or_none[T: NamespacedResource](
    client: AsyncClient, kind: type[T], name: str, namespace: str
) -> T | None:
    try:
        return await client.get(kind, name, namespace=namespace)
    except ApiError as exc:
        if exc.status.code != 404:
            raise
        return None


def owned_by(obj: ManagedResource | Deployment | Pod, uid: str) -> bool:
    if not obj.metadata:
        return False
    return any(ref.controller and ref.uid == uid for ref in obj.metadata.ownerReferences or [])


async def ensure(
    client: AsyncClient, owner: ClusterMetadata, desired: ManagedResource
) -> ManagedResource:
    meta = desired.metadata
    if not meta or not meta.name or meta.namespace != owner.namespace:
        raise Blocked("Missing resource name or mismatched namespace")
    kind = type(desired)
    current = await get_or_none(client, kind, meta.name, owner.namespace)
    meta.ownerReferences = [
        OwnerReference(
            apiVersion=f"{GROUP}/{VERSION}",
            kind="RiffleCluster",
            name=owner.name,
            uid=owner.uid,
            controller=True,
            blockOwnerDeletion=False,
        )
    ]
    if current is None:
        # A concurrent create must result in a conflict, never an implicit adoption.
        return await client.create(desired)
    if not current.metadata or not owned_by(current, owner.uid):
        raise Blocked(f"{kind.__name__}/{meta.name} belongs to another owner")
    if current.metadata.deletionTimestamp:
        raise Blocked(f"{kind.__name__}/{meta.name} is terminating")
    if isinstance(current, ControllerRevision) and isinstance(desired, ControllerRevision):
        if current.revision != desired.revision or (current.metadata.annotations or {}).get(
            SPEC_HASH
        ) != (meta.annotations or {}).get(SPEC_HASH):
            raise Blocked(f"Refusing to overwrite ControllerRevision/{meta.name}")
        return current
    if isinstance(current, ConfigMap) and isinstance(desired, ConfigMap) and desired.immutable:
        if (
            not current.immutable
            or not current.data
            or not desired.data
            or current.data.keys() != desired.data.keys()
            or (current.metadata.annotations or {}).get(SPEC_HASH)
            != (meta.annotations or {}).get(SPEC_HASH)
            or any(
                tomllib.loads(current.data[k]) != tomllib.loads(v) for k, v in desired.data.items()
            )
        ):
            raise Blocked(f"Refusing to overwrite immutable ConfigMap/{meta.name}")
        return current
    if isinstance(current, StatefulSet) and isinstance(desired, StatefulSet):
        if (current.spec.replicas or 0) > (desired.spec.replicas or 0):
            raise Blocked(f"Refusing to shrink StatefulSet/{meta.name} in place")
        if REVISION in (meta.labels or {}):
            live = Revision.read(current)
            if (
                str(live.number) != (meta.labels or {})[REVISION]
                or live.spec_hash != (meta.annotations or {}).get(SPEC_HASH)
                or not desired.spec.template.spec
                or live.image != desired.spec.template.spec.containers[0].image
                or not any(
                    volume.name == "config"
                    and volume.configMap
                    and volume.configMap.name == live.config_map
                    for volume in desired.spec.template.spec.volumes or []
                )
            ):
                raise Blocked(f"Refusing to replace Worker revision in place: {meta.name}")
            # An existing revision is immutable. Scale only, never rewrite its Pod template.
            if live.replicas == desired.spec.replicas:
                return current
            return await client.patch(
                StatefulSet,
                meta.name,
                {
                    "metadata": {"resourceVersion": current.metadata.resourceVersion},
                    "spec": {"replicas": desired.spec.replicas},
                },
                namespace=owner.namespace,
                patch_type=PatchType.MERGE,
            )
        # Put the new template and its partition in the same write. Keep the
        # gate across restarts until the replacement has recovered its registry.
        strategy = desired.spec.updateStrategy
        if desired.spec.replicas == 2 and strategy and strategy.rollingUpdate:
            if partitioned(current) or runtime_hash(current.spec.template) != runtime_hash(
                desired.spec.template
            ):
                strategy.rollingUpdate.partition = 1
    # Claim only our declared fields, on the exact version we checked above.
    meta.resourceVersion = current.metadata.resourceVersion
    if isinstance(current, PodMonitor):
        # Labels set by POST are owned by Update as well as Apply. Omitting
        # them from an apply alone leaves the original Prometheus selector active.
        removed = {
            key[2:]: None
            for entry in current.metadata.managedFields or []
            if entry.manager == FIELD_MANAGER and entry.operation == "Update"
            for key in (entry.fieldsV1 or {}).get("f:metadata", {}).get("f:labels", {})
            if key.startswith("f:") and key[2:] not in (meta.labels or {})
        }
        if removed:
            updated = await client.patch(
                PodMonitor,
                meta.name,
                {"metadata": {"resourceVersion": meta.resourceVersion, "labels": removed}},
                namespace=owner.namespace,
                patch_type=PatchType.MERGE,
            )
            assert updated.metadata
            meta.resourceVersion = updated.metadata.resourceVersion
    return await client.apply(desired, force=True)


def partitioned(sts: StatefulSet) -> bool:
    strategy = sts.spec.updateStrategy
    return bool(strategy and strategy.rollingUpdate and strategy.rollingUpdate.partition)


async def registered_servers(endpoint: str) -> tuple[set[str], bool]:
    async with grpc.aio.insecure_channel(endpoint) as channel:
        stub = CoordinatorServerStub(channel)
        servers = await stub.getShuffleServerList(Empty(), timeout=3)
        service = await stub.checkServiceAvailable(Empty(), timeout=3)
        return {server.id for server in servers.servers}, service.available


def worker_inventory(pods: list[Pod], owner_uid: str | None) -> tuple[int, int, set[str]]:
    replicas = ready = 0
    worker_ids: set[str] = set()
    for pod in pods:
        if not pod.metadata or pod.metadata.deletionTimestamp or not pod.status:
            continue
        if owner_uid and not owned_by(pod, owner_uid):
            continue
        replicas += 1
        if any(c.type == "Ready" and c.status == "True" for c in pod.status.conditions or []):
            ready += 1
        if pod.status.podIP:
            # Keep in sync with riffle-server/src/util.rs::generate_worker_uid.
            worker_ids.add(worker_id(pod.status.podIP))
    return replicas, ready, worker_ids


def scheduling_failure(pod: Pod) -> str | None:
    if not pod.metadata or pod.metadata.deletionTimestamp or not pod.status:
        return None
    for condition in pod.status.conditions or []:
        if (
            condition.type == "PodScheduled"
            and condition.status == "False"
            and condition.reason == "Unschedulable"
        ):
            return f"{pod.metadata.name}: {condition.message or 'No eligible node'}"
    return None


type Reason = Literal[
    "StartingCoordinator",
    "RollingCoordinator",
    "CoordinatorUnavailable",
    "CoordinatorDegraded",
    "WorkersRegistered",
    "WaitingForWorkers",
    "Unschedulable",
    "Blocked",
    "Upgrading",
    "ScalingDown",
]


@dataclass(frozen=True)
class Observation:
    reason: Reason
    message: str
    ready: int = 0
    registered: int = 0
    replicas: int = 0
    endpoints: list[str] = field(default_factory=list)
    available: int = 0
    ready_coordinators: int = 0
    desired_workers: int | None = None
    upgrade: Progress | None = None
    scale_down: ScaleDown | None = None
    worker: WorkerVersions | None = None
    monitor: ClusterCondition | None = None


def condition(
    meta: ClusterMetadata,
    previous: ClusterStatus | None,
    kind: Literal["Ready", "PodMonitorReady"],
    ready: bool,
    reason: str,
    message: str,
) -> ClusterCondition:
    value = "True" if ready else "False"
    conditions = previous.get("conditions", []) if previous else []
    old = next((c for c in conditions if c["type"] == kind), None)
    return {
        "type": kind,
        "status": value,
        "reason": reason,
        "message": message,
        "observedGeneration": meta.generation,
        "lastTransitionTime": old["lastTransitionTime"]
        if old and old["status"] == value
        else datetime.now(UTC).isoformat(timespec="seconds"),
    }


async def reconcile_monitor(
    client: AsyncClient,
    meta: ClusterMetadata,
    settings: PodMonitorSpec,
    previous: ClusterStatus | None,
) -> ClusterCondition | None:
    # Avoid touching the optional API on clusters that never enabled monitoring.
    if not settings.enabled and not (
        previous and any(c["type"] == "PodMonitorReady" for c in previous.get("conditions", []))
    ):
        return None
    name = f"{meta.name}-monitor"
    try:
        async with asyncio.timeout(5):
            if not settings.enabled:
                current = await get_or_none(client, PodMonitor, name, meta.namespace)
                if current and owned_by(current, meta.uid):
                    await client.delete(PodMonitor, name, namespace=meta.namespace)
                return None
            await ensure(client, meta, pod_monitor(meta, settings))
        return condition(
            meta, previous, "PodMonitorReady", True, "Reconciled", f"PodMonitor/{name} synced"
        )
    except ApiError as exc:
        reason = {404: "CRDNotFound", 403: "Forbidden"}.get(exc.status.code, "ReconcileFailed")
        message = (
            "Install the monitoring.coreos.com/v1 PodMonitor CRD to enable scraping"
            if reason == "CRDNotFound"
            else str(exc)
        )
    except Blocked as exc:
        reason, message = "ResourceConflict", str(exc)
    except (TimeoutError, httpx2.HTTPError) as exc:
        reason, message = "ReconcileFailed", str(exc) or "PodMonitor request timed out"
    return condition(meta, previous, "PodMonitorReady", False, reason, message)


def status_for(
    meta: ClusterMetadata, result: Observation, previous: ClusterStatus | None
) -> ClusterStatus:
    if result.reason == "CoordinatorDegraded":
        phase = "Degraded"
    elif result.reason == "WorkersRegistered":
        phase = "Ready"
    elif result.reason == "ScalingDown":
        phase = "ScalingDown"
    elif result.reason in ("Upgrading", "RollingCoordinator"):
        phase = "Upgrading"
    else:
        phase = "Blocked" if result.reason == "Blocked" else "Pending"

    def progress(current: int, desired: int | None) -> str:
        return f"{current}/{desired}" if desired else "-"

    status: ClusterStatus = {
        "observedGeneration": meta.generation,
        "phase": phase,
        "coordinatorEndpoint": f"{meta.name}-coordinator:{COORDINATOR_PORT}",
        "coordinatorEndpoints": result.endpoints,
        "availableCoordinators": result.available,
        "replicas": result.replicas,
        "readyReplicas": result.ready,
        "registeredReplicas": result.registered,
        "display": {
            "coordinators": progress(result.ready_coordinators, len(result.endpoints)),
            "workers": progress(result.ready, result.desired_workers),
            "registered": progress(result.registered, result.desired_workers),
        },
        "conditions": [
            condition(
                meta,
                previous,
                "Ready",
                phase in ("Ready", "Degraded"),
                result.reason,
                result.message,
            )
        ],
    }
    if result.monitor:
        status["conditions"].append(result.monitor)
    if result.worker:
        status["worker"] = result.worker
    elif previous and previous.get("worker"):
        status["worker"] = previous["worker"]
    if result.upgrade:
        status["upgrade"] = result.upgrade.model_dump(by_alias=True)
    elif (
        result.reason in ("Blocked", "RollingCoordinator") and previous and previous.get("upgrade")
    ):
        status["upgrade"] = {**previous["upgrade"], "stableSince": None, "fingerprint": None}
    if result.scale_down:
        status["scaleDown"] = result.scale_down.model_dump(by_alias=True, exclude_none=True)
    elif (
        result.reason in ("Blocked", "RollingCoordinator")
        and previous
        and previous.get("scaleDown")
    ):
        saved = previous["scaleDown"].copy()
        for key in ("stableSince", "fingerprint", "lastSample"):
            saved.pop(key, None)
        status["scaleDown"] = saved
    return status


async def retire(
    client: AsyncClient, meta: ClusterMetadata, source: Revision, target: Revision
) -> None:
    for expected in (source, target):
        live = await client.get(StatefulSet, expected.name, namespace=meta.namespace)
        if not owned_by(live, meta.uid) or Revision.read(live) != expected:
            raise Blocked("Worker revision changed during cleanup")
    parent = await client.get(Cluster, meta.name, namespace=meta.namespace)
    if ClusterMetadata.model_validate(parent["metadata"]) != meta or parent["metadata"].get(
        "deletionTimestamp"
    ):
        raise Blocked("Cluster changed during cleanup")
    recorded = parent.get("status", {}).get("upgrade", {})
    if (
        recorded.get("phase") != "Cleaning"
        or recorded.get("fromUid") != source.uid
        or recorded.get("toUid") != target.uid
    ):
        raise Blocked("Upgrade changed during cleanup")
    await client.delete(
        StatefulSet, source.name, namespace=meta.namespace, cascade=CascadeType.FOREGROUND
    )


async def shrink(
    client: AsyncClient,
    meta: ClusterMetadata,
    target: Revision,
    progress: ScaleDown,
    checked: ScaleFleet,
) -> None:
    """Only shrink the exact StatefulSet and Pod identities verified for decommission."""
    live = await client.get(StatefulSet, target.name, namespace=meta.namespace)
    if (
        not live.metadata
        or not live.metadata.resourceVersion
        or not owned_by(live, meta.uid)
        or Revision.read(live) != target
        or target.terminating
        or progress.phase != "Cleaning"
        or target.uid != progress.worker_uid
        or target.replicas != progress.from_replicas
        or progress.cancelling
    ):
        raise Blocked("Worker StatefulSet changed during scale-down cleanup")
    pods = [
        p
        async for p in client.list(
            Pod, namespace=meta.namespace, labels={**labels(meta.name, "worker")}
        )
        if owned_by(p, target.uid)
    ]
    if scale_fleet(target.name, pods, progress) != checked:
        raise Blocked("Worker Pods changed during scale-down cleanup")
    parent = await client.get(Cluster, meta.name, namespace=meta.namespace)
    recorded = parent.get("status", {}).get("scaleDown", {})
    if (
        ClusterMetadata.model_validate(parent["metadata"]) != meta
        or parent["metadata"].get("deletionTimestamp")
        or parent["spec"]["worker"]["replicas"] != progress.to_replicas
        or recorded.get("phase") != "Cleaning"
        or recorded.get("workerUid") != target.uid
        or recorded.get("fromReplicas") != target.replicas
        or recorded.get("toReplicas") != progress.to_replicas
        or not progress.fingerprint
        or recorded.get("fingerprint") != progress.fingerprint
    ):
        raise Blocked("Scale-down intent changed during cleanup")
    await client.patch(
        StatefulSet,
        target.name,
        {
            "metadata": {"resourceVersion": live.metadata.resourceVersion},
            "spec": {"replicas": progress.to_replicas},
        },
        namespace=meta.namespace,
        patch_type=PatchType.MERGE,
    )


async def sync_scale_down(
    client: AsyncClient,
    meta: ClusterMetadata,
    target: Revision,
    pods: list[Pod],
    peers: Peers,
    activated: Fleet | None,
    settings: DecommissionSettings,
    progress: ScaleDown,
    observed: Observation,
) -> Observation:
    now = datetime.now(UTC)
    if progress.expired(settings, now):
        progress.reset_window()
        progress.phase = "Paused"
        message = (
            f"Timeout after {settings.decommission_timeout}. "
            "Extend the scale-down timeout or restore replicas."
        )
    else:
        fleet = scale_fleet(target.name, pods, progress)
        cleaning = progress.phase == "Cleaning"
        rolling = observed.reason == "RollingCoordinator"
        count = len(observed.endpoints)
        message = await advance_scale_down(
            peers,
            coordinator_pod_hosts(meta.name, count),
            fleet,
            settings,
            progress,
            now,
            quorum_ready=not rolling and observed.ready_coordinators == count,
            activated=activated,
        )
        if rolling:
            return observed
        if message is None:
            if progress.to_replicas > target.replicas:
                return replace(
                    observed,
                    reason="WaitingForWorkers",
                    message="Cancelled scale-down, ready to scale out",
                )
            return observed
        # The preceding reconcile must have persisted the same cleanup intent.
        if cleaning and progress.phase == "Cleaning":
            await shrink(client, meta, target, progress, fleet)
    return replace(observed, reason="ScalingDown", message=message, scale_down=progress)


async def worker_revisions(client: AsyncClient, meta: ClusterMetadata) -> list[Revision]:
    """Pin old image-only StatefulSets to their actual config before any desired writes."""
    sets = []
    async for obj in client.list(
        StatefulSet, namespace=meta.namespace, labels={**labels(meta.name, "worker")}
    ):
        if not owned_by(obj, meta.uid) or not obj.metadata:
            raise Blocked("Worker StatefulSet belongs to another owner")
        rev = Revision.read(obj)
        if rev.config_map == f"{meta.name}-config":
            cm = await get_or_none(client, ConfigMap, rev.config_map, meta.namespace)
            if (
                not cm
                or not owned_by(cm, meta.uid)
                or not cm.data
                or not cm.data.get("worker.toml")
            ):
                raise Blocked("Missing or foreign legacy Worker configuration")
            shared = cm.data["worker.toml"]
            digest = runtime_hash(obj.spec.template, shared)
            if rev.spec_hash and rev.spec_hash != digest:
                raise Blocked("Legacy Worker configuration changed in place")
            if not rev.spec_hash:
                obj = await client.patch(
                    StatefulSet,
                    rev.name,
                    {
                        "metadata": {
                            "resourceVersion": obj.metadata.resourceVersion,
                            "annotations": {SPEC_HASH: digest},
                        }
                    },
                    namespace=meta.namespace,
                    patch_type=PatchType.MERGE,
                )
                rev = Revision.read(obj)
        elif not rev.spec_hash or rev.config_map != f"{meta.name}-worker-config-r{rev.number}":
            raise Blocked(f"Unrecognized Worker configuration for {rev.name}")
        sets.append(rev)
    return sets


async def prune_history(
    client: AsyncClient, meta: ClusterMetadata, target: Revision, history: list[int], limit: int
) -> None:
    # Called with a single live revision. Never retire its ConfigMap, even after rollback.
    async for cm in client.list(
        ConfigMap, namespace=meta.namespace, labels={**labels(meta.name, "worker-config")}
    ):
        if not cm.metadata or not owned_by(cm, meta.uid) or cm.metadata.deletionTimestamp:
            continue
        number = (cm.metadata.labels or {}).get(REVISION)
        if (
            number
            and cm.metadata.name == f"{meta.name}-worker-config-r{number}"
            and cm.metadata.name != target.config_map
            and cm.immutable
        ):
            await client.delete(ConfigMap, cm.metadata.name, namespace=meta.namespace)
    for number in sorted((n for n in history if n != target.number), reverse=True)[limit - 1 :]:
        await client.delete(
            ControllerRevision, f"{meta.name}-worker-r{number}", namespace=meta.namespace
        )


async def coordinator_rollout(
    client: AsyncClient,
    meta: ClusterMetadata,
    sts: StatefulSet,
    endpoints: list[str],
    sets: list[Revision],
    was_rolling: bool,
) -> Observation | None:
    """Wait for the new Coordinator to learn the live fleet before replacing its peer."""
    assert sts.metadata and sts.metadata.name
    status = sts.status
    ready = (status.readyReplicas or 0) if status else 0
    updated = (status.updatedReplicas or 0) if status else 0
    observed = bool(status and status.observedGeneration == sts.metadata.generation)
    complete = bool(observed and status and status.currentRevision == status.updateRevision)
    gated = partitioned(sts)
    count = len(endpoints)
    if complete and not gated and not was_rolling:
        # Ordinary outages still report Degraded when the surviving peer can serve.
        return None

    message = (
        f"Rolling Coordinator: {updated if observed else 0}/{count} updated, {ready}/{count} ready"
    )
    if not sets:
        # A cluster edited during cold start has no Worker registrations to wait for.
        if not gated:
            return None
        result = Observation(
            "StartingCoordinator", message, endpoints=endpoints, ready_coordinators=ready
        )
    else:
        pods = [
            pod
            async for pod in client.list(
                Pod, namespace=meta.namespace, labels={**labels(meta.name, "worker")}
            )
            if any(owned_by(pod, rev.uid) and not rev.terminating for rev in sets)
        ]
        # Both fleets may be live during Worker decommission. Check all Ready Workers
        # without waiting for a replacement fleet that has not started yet.
        fleet = ready_fleet(pods)
        live = [p for p in pods if p.status and p.status.podIP in fleet]
        desired = max(len(live), sets[0].replicas)
        result = await observe_workers(live, None, desired, endpoints)
        if result.available != count:
            message += f". {result.message}"
        elif complete and not gated and ready == updated == count:
            return None
        result = replace(result, reason="RollingCoordinator", message=message)
    if (
        gated
        and observed
        and updated >= 1
        and ready == count
        and (not sets or result.available == count)
    ):
        await client.patch(
            StatefulSet,
            sts.metadata.name,
            {
                "metadata": {"resourceVersion": sts.metadata.resourceVersion},
                "spec": {"updateStrategy": {"rollingUpdate": {"partition": 0}}},
            },
            namespace=meta.namespace,
            patch_type=PatchType.MERGE,
        )
    return result


async def prune_coordinator_configs(
    client: AsyncClient, meta: ClusterMetadata, sts: StatefulSet
) -> None:
    """Remove superseded snapshots only once Kubernetes has finished the rollout."""
    active = config_name(sts.spec.template)
    if (
        not active
        or not sts.metadata
        or not sts.status
        or sts.status.observedGeneration != sts.metadata.generation
        or sts.status.currentRevision != sts.status.updateRevision
        or sts.status.readyReplicas != sts.spec.replicas
        or sts.status.updatedReplicas != sts.spec.replicas
    ):
        return
    async for cm in client.list(
        ConfigMap, namespace=meta.namespace, labels={**labels(meta.name, "coordinator-config")}
    ):
        if (
            cm.metadata
            and cm.metadata.name
            and cm.metadata.name.startswith(f"{meta.name}-coordinator-config-")
            and cm.metadata.name != active
            and cm.immutable
            and owned_by(cm, meta.uid)
            and not cm.metadata.deletionTimestamp
        ):
            await client.delete(ConfigMap, cm.metadata.name, namespace=meta.namespace)


async def sync_cluster(
    client: AsyncClient,
    meta: ClusterMetadata,
    spec: ClusterSpec,
    previous: Progress | None = None,
    activated: Fleet | None = None,
    versions: WorkerVersions | None = None,
    was_rolling: bool = False,
    previous_scale: ScaleDown | None = None,
) -> Observation:
    name, namespace = meta.name, meta.namespace
    desired = spec.worker.replicas
    allowed_paths = os.environ.get("RIFFLE_HOST_PATHS", "").split(",")
    for disk in spec.worker.disks or []:
        if isinstance(disk, HostPathDisk) and disk.path not in allowed_paths:
            raise Blocked(f"Directory {disk.path} is not in the operator's RIFFLE_HOST_PATHS")
    # A legacy Deployment has an overlapping selector and a non-headless
    # Service. Never silently replace its quorum under running Workers.
    legacy = await get_or_none(client, Deployment, f"{name}-coordinator", namespace)
    if legacy and owned_by(legacy, meta.uid):
        raise Blocked("Legacy coordinator Deployment detected. Migrate to a new RiffleCluster.")

    endpoints = coordinator_endpoints(meta, spec.coordinator.replicas)
    sets = await worker_revisions(client, meta)
    digest = runtime_hash(pod_template(name, spec, "worker"), worker_config(meta, spec))
    history = {
        obj.revision: (obj.metadata.annotations or {}).get(SPEC_HASH)
        async for obj in client.list(
            ControllerRevision, namespace=namespace, labels={**labels(name, "worker-history")}
        )
        if obj.metadata
        and owned_by(obj, meta.uid)
        and obj.revision
        and obj.metadata.name == f"{name}-worker-r{obj.revision}"
        and not obj.metadata.deletionTimestamp
    }
    plan = plan_revision(sets, spec.worker, digest, history, versions, previous)
    revision, source = plan.number, plan.source
    if previous_scale and (source or previous):
        raise Blocked("Finish Worker scale-down before changing Worker runtime settings")
    scale = plan_scale_down(plan.existing, desired, previous_scale)
    if scale and previous:
        raise Blocked("Cannot scale down during a Worker upgrade")
    if plan.reservation:
        # Commit before creating children. A retry reuses the same number.
        return Observation(
            "Upgrading",
            "Reserved a new Worker revision",
            worker=plan.versions,
            endpoints=endpoints,
            desired_workers=desired,
            upgrade=plan.reservation,
        )
    # Older clusters share one mutable ConfigMap with their original Workers.
    # Reuse it unchanged until a different Coordinator configuration is requested.
    shared = await get_or_none(client, ConfigMap, f"{name}-config", namespace)
    legacy_coordinator = bool(
        shared
        and owned_by(shared, meta.uid)
        and not (shared.metadata and shared.metadata.deletionTimestamp)
        and shared.data
        and shared.data.get("coordinator.toml")
        and tomllib.loads(shared.data["coordinator.toml"])
        == tomllib.loads(coordinator_config(spec))
    )
    target = None
    rolling = None
    for manifest in resources(
        meta,
        spec,
        revision,
        legacy_coordinator=legacy_coordinator,
        legacy_target=bool(plan.existing and plan.existing.config_map == f"{name}-config"),
    ):
        if (
            scale
            and isinstance(manifest, StatefulSet)
            and manifest.metadata
            and REVISION in (manifest.metadata.labels or {})
        ):
            # Only shrink() may lower the live count. Also defer any scale-out until
            # cancelled Workers have rejoined the assignment pool.
            assert plan.existing
            manifest.spec.replicas = plan.existing.replicas
        obj = await ensure(client, meta, manifest)
        if not isinstance(obj, StatefulSet) or not obj.metadata:
            continue
        if REVISION in (obj.metadata.labels or {}):
            target = Revision.read(obj)
            continue
        rolling = await coordinator_rollout(client, meta, obj, endpoints, sets, was_rolling)
        if rolling:
            # Pause Worker replacements and scale-out, but still activate any
            # restarted Workers. Otherwise the new Coordinator may never serve.
            if source or not plan.existing or (not scale and plan.existing.replicas != desired):
                return rolling
            target = plan.existing
            break
        await prune_coordinator_configs(client, meta, obj)
        ready_coordinators = (obj.status.readyReplicas or 0) if obj.status else 0
        if ready_coordinators != len(endpoints):
            if not sets:
                async for pod in client.list(
                    Pod, namespace=namespace, labels={**labels(name, "coordinator")}
                ):
                    if failure := scheduling_failure(pod):
                        return Observation(
                            "Unschedulable",
                            failure,
                            endpoints=endpoints,
                            ready_coordinators=ready_coordinators,
                            desired_workers=desired,
                        )
                return Observation(
                    "StartingCoordinator",
                    "Waiting for all coordinator gRPC listeners",
                    endpoints=endpoints,
                    ready_coordinators=ready_coordinators,
                    desired_workers=desired,
                )
    if not target:
        raise Blocked("Worker StatefulSet missing UID")
    if target.spec_hash != digest or (plan.existing and target.uid != plan.existing.uid):
        raise Blocked("Worker target changed while reconciling")
    if not source:
        await prune_history(client, meta, target, list(history), spec.worker.revision_history_limit)

    pods = [
        pod
        async for pod in client.list(Pod, namespace=namespace, labels={**labels(name, "worker")})
    ]
    owned = [p for p in pods if owned_by(p, target.uid)]
    observed = replace(
        rolling or await observe_workers(owned, target.uid, target.replicas, endpoints),
        worker=plan.versions,
        desired_workers=desired,
    )
    if scale and scale.phase == "Cleaning" and target.replicas == scale.to_replicas:
        # The StatefulSet patch is committed. Do not reactivate terminating Pods.
        if any(p.metadata and p.metadata.name in scale.workers_to_remove for p in owned):
            return replace(
                observed,
                reason="ScalingDown",
                message="Waiting for decommissioned Pods to disappear",
                scale_down=scale,
            )
        scale = None
    if scale and scale is not previous_scale:
        # Save the target and the lowest ordinal before issuing any exclusion RPC.
        return replace(
            observed, reason="ScalingDown", message="Preparing Worker scale-down", scale_down=scale
        )
    new = ready_fleet(owned)
    progress = Progress.resume(source, target, previous) if source else None
    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=4)) as session:
        peers = Peers(session, spec.worker)
        try:
            if scale:
                return await sync_scale_down(
                    client,
                    meta,
                    target,
                    owned,
                    peers,
                    activated,
                    spec.worker.scale_down,
                    scale,
                    observed,
                )
            if not source or not progress:
                await activate_workers(peers, new, activated)
                return observed
            if activated is not None:
                activated.clear()
            if source.terminating:
                progress.phase = "Cleaning"
                message = "Waiting for the old Worker StatefulSet to disappear"
            else:
                source_pods = [p for p in pods if owned_by(p, source.uid)]
                old = ready_fleet(source_pods)
                # The two fleets can have different heartbeat intervals.
                cm = await get_or_none(client, ConfigMap, source.config_map, namespace)
                if (
                    not cm
                    or not owned_by(cm, meta.uid)
                    or not cm.data
                    or not cm.data.get("worker.toml")
                ):
                    raise Blocked("Cannot verify source Worker configuration")
                interval = tomllib.loads(cm.data["worker.toml"]).get("heartbeat_interval_seconds")
                peers.source_limits = dict.fromkeys(
                    map(worker_id, old), peers.heartbeat_limit(interval)
                )
                hosts = coordinator_pod_hosts(name, len(endpoints))
                cleaning = progress.phase == "Cleaning"
                message = await advance(
                    peers,
                    hosts,
                    old,
                    new,
                    desired,
                    spec.worker.upgrade,
                    progress,
                    datetime.now(UTC),
                    quorum_ready=observed.reason == "WorkersRegistered",
                    pending_uids=never_started(source_pods),
                )
                # Persist cleanup intent before deleting. Check readiness, safety and
                # traffic again on the following reconciliation.
                if cleaning and progress.phase == "Cleaning":
                    await retire(client, meta, source, target)
                elif observed.reason == "Unschedulable":
                    message += f". {observed.message}"
        except (
            Blocked,
            aiohttp.ClientError,
            TimeoutError,
            grpc.aio.AioRpcError,
            ValidationError,
        ) as exc:
            message = f"Worker lifecycle check failed: {exc}"
            if scale:
                scale.reset_window()
                scale.phase = "Preparing"
                return replace(observed, reason="ScalingDown", message=message, scale_down=scale)
            if not progress:
                if rolling:
                    return replace(rolling, message=f"{rolling.message}. {message}")
                return replace(observed, reason="WaitingForWorkers", message=message)
            progress.reset_window()
            if progress.phase == "Cleaning":
                progress.phase = "Decommissioning"
    return replace(observed, reason="Upgrading", message=message, upgrade=progress)


async def observe_workers(
    pods: list[Pod], worker_uid: str | None, desired: int, endpoints: list[str]
) -> Observation:
    async def probe(endpoint: str) -> tuple[set[str], bool] | None:
        try:
            return await registered_servers(endpoint)
        except grpc.aio.AioRpcError:
            return None

    results = await asyncio.gather(*(probe(endpoint) for endpoint in endpoints))
    replicas, ready, worker_ids = worker_inventory(pods, worker_uid)
    registered = available = 0
    problems = []
    for endpoint, result in zip(endpoints, results, strict=True):
        if result is None:
            problems.append(f"{endpoint} unreachable")
            continue
        servers, serving = result
        count = len(worker_ids & servers)
        # Never combine disjoint registrations from different coordinators.
        registered = max(registered, count)
        if serving and count == desired:
            available += 1
        else:
            problems.append(f"{endpoint} registered {count}/{desired}, serving {serving}")

    def report(reason: Reason, message: str) -> Observation:
        return Observation(
            reason,
            message,
            ready=ready,
            registered=registered,
            replicas=replicas,
            endpoints=endpoints,
            available=available,
            # A responsive coordinator stays up while new Workers register.
            ready_coordinators=sum(result is not None for result in results),
            desired_workers=desired,
        )

    if ready == replicas == desired and available:
        if problems:
            return report("CoordinatorDegraded", "; ".join(problems))
        return report(
            "WorkersRegistered", "All workers ready and registered with every coordinator"
        )
    for pod in pods:
        if (not worker_uid or owned_by(pod, worker_uid)) and (failure := scheduling_failure(pod)):
            return report("Unschedulable", failure)
    return report(
        "CoordinatorUnavailable" if all(r is None for r in results) else "WaitingForWorkers",
        ", ".join([f"Desired {desired}, ready {ready}", *problems]),
    )


async def reconcile_spec(
    client: AsyncClient,
    meta: ClusterMetadata,
    raw_spec: object,
    logger: kopf.Logger,
    previous: ClusterStatus | None = None,
    activated: Fleet | None = None,
) -> Observation:
    """Validate the untrusted API payload before touching any child resources."""
    try:
        spec = ClusterSpec.model_validate(raw_spec)
    except ValidationError as exc:
        error = exc.errors(include_input=False, include_url=False)[0]
        path = ".".join(["spec", *map(str, error["loc"])])
        return Observation("Blocked", f"{path}: {error['msg']}")

    try:
        last = previous.get("upgrade") if previous else None
        scale = previous.get("scaleDown") if previous else None
        result = await sync_cluster(
            client,
            meta,
            spec,
            Progress.model_validate(last) if last else None,
            activated,
            previous.get("worker") if previous else None,
            any(c["reason"] == "RollingCoordinator" for c in previous.get("conditions", []))
            if previous
            else False,
            ScaleDown.model_validate(scale) if scale else None,
        )
    except tomllib.TOMLDecodeError as exc:
        result = Observation("Blocked", f"Invalid configuration TOML: {exc}")
    except Blocked as exc:
        result = Observation("Blocked", str(exc))
    except ApiError as exc:
        if exc.status.code in (409, 429) or (exc.status.code or 0) >= 500:
            raise kopf.TemporaryError(str(exc), delay=3) from exc
        logger.error("Could not reconcile %s: %s", meta.name, exc)
        result = Observation("Blocked", str(exc))

    monitor = await reconcile_monitor(client, meta, spec.monitoring.pod_monitor, previous)
    return replace(result, monitor=monitor)


@kopf.on.create(GROUP, VERSION, PLURAL)
@kopf.on.resume(GROUP, VERSION, PLURAL)
@kopf.on.update(GROUP, VERSION, PLURAL, field="spec")
@kopf.timer(GROUP, VERSION, PLURAL, interval=5)
async def reconcile(
    name: str,
    namespace: str | None,
    uid: str,
    memo: kopf.Memo,
    logger: kopf.Logger,
    **_: object,
) -> None:
    if namespace is None:
        raise kopf.PermanentError("RiffleCluster requires a namespace")
    # Kopf timers and event handlers can overlap. A queued event can also be stale.
    lock: asyncio.Lock = memo.setdefault("lock", asyncio.Lock())
    async with lock:
        client: AsyncClient = memo["client"]
        cluster = await get_or_none(client, Cluster, name, namespace)
        if (
            not cluster
            or cluster["metadata"]["uid"] != uid
            or cluster["metadata"].get("deletionTimestamp")
        ):
            return
        meta = ClusterMetadata.model_validate(cluster["metadata"])
        previous = cluster.get("status")
        activated: Fleet = memo.setdefault("activated", {})
        result = await reconcile_spec(
            client, meta, cluster.get("spec"), logger, previous, activated
        )
        status = status_for(meta, result, previous)
        if status != previous:
            # Commit before releasing the lock. Never overwrite a concurrent spec or
            # status update, or let an old timer restore a completed operation.
            try:
                await client.patch(
                    Cluster.Status,
                    name,
                    [
                        {
                            "op": "test",
                            "path": "/metadata/resourceVersion",
                            "value": cluster["metadata"]["resourceVersion"],
                        },
                        {"op": "add", "path": "/status", "value": status},
                    ],
                    namespace=namespace,
                    patch_type=PatchType.JSON,
                )
            except ApiError as exc:
                if exc.status.code not in (409, 422):
                    raise
                raise kopf.TemporaryError(str(exc), delay=2) from exc
