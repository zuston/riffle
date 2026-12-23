"""Namespace-scoped RiffleCluster controller."""

import asyncio
import logging
import os
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from typing import Literal

import aiohttp
import grpc
import kopf
from google.protobuf.empty_pb2 import Empty
from lightkube import ApiError, AsyncClient
from lightkube.core.resource import NamespacedResource
from lightkube.generic_resource import create_namespaced_resource
from lightkube.models.meta_v1 import OwnerReference
from lightkube.resources.apps_v1 import Deployment, StatefulSet
from lightkube.resources.core_v1 import Pod
from lightkube.types import CascadeType
from pydantic import ValidationError

from models import ClusterMetadata, ClusterSpec, ClusterStatus, HostPathDisk
from resources import (
    COORDINATOR_PORT,
    REVISION,
    ManagedResource,
    coordinator_endpoints,
    coordinator_pod_hosts,
    labels,
    resources,
)
from uniffle_pb2_grpc import CoordinatorServerStub
from upgrade import (
    Blocked,
    Fleet,
    Peers,
    Progress,
    Revision,
    advance,
    batch,
    ready_fleet,
    select_revision,
    worker_id,
)

GROUP, VERSION, PLURAL = "riffle.io", "v1alpha1", "riffleclusters"
Cluster = create_namespaced_resource(GROUP, VERSION, "RiffleCluster", PLURAL)


@kopf.on.startup()
async def startup(settings: kopf.OperatorSettings, memo: kopf.Memo, **_: object) -> None:
    logging.getLogger("httpx2").setLevel(logging.WARNING)
    logging.getLogger("aiohttp.access").setLevel(logging.WARNING)
    settings.scanning.disabled = True
    settings.posting.enabled = False
    settings.persistence.progress_storage = kopf.AnnotationsProgressStorage()
    memo["client"] = AsyncClient(field_manager="riffle-operator")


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
    if isinstance(current, StatefulSet) and isinstance(desired, StatefulSet):
        if (current.spec.replicas or 0) > (desired.spec.replicas or 0):
            raise Blocked(f"Refusing to shrink StatefulSet/{meta.name} in place")
        if REVISION in (meta.labels or {}) and (
            (current.metadata.labels or {}).get(REVISION) != (meta.labels or {})[REVISION]
            or not current.spec.template.spec
            or not desired.spec.template.spec
            or current.spec.template.spec.containers[0].image
            != desired.spec.template.spec.containers[0].image
        ):
            raise Blocked(f"Refusing to replace Worker revision in place: {meta.name}")
    # Claim only our declared fields, on the exact version we checked above.
    meta.resourceVersion = current.metadata.resourceVersion
    return await client.apply(desired, force=True)


async def registered_servers(endpoint: str) -> tuple[set[str], bool]:
    async with grpc.aio.insecure_channel(endpoint) as channel:
        stub = CoordinatorServerStub(channel)
        servers = await stub.getShuffleServerList(Empty(), timeout=3)
        service = await stub.checkServiceAvailable(Empty(), timeout=3)
        return {server.id for server in servers.servers}, service.available


def worker_inventory(pods: list[Pod], owner_uid: str) -> tuple[int, int, set[str]]:
    replicas = ready = 0
    worker_ids: set[str] = set()
    for pod in pods:
        if not pod.metadata or pod.metadata.deletionTimestamp or not pod.status:
            continue
        if not owned_by(pod, owner_uid):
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
    "CoordinatorUnavailable",
    "CoordinatorDegraded",
    "WorkersRegistered",
    "WaitingForWorkers",
    "Unschedulable",
    "Blocked",
    "Upgrading",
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


def status_for(
    meta: ClusterMetadata, result: Observation, previous: ClusterStatus | None
) -> ClusterStatus:
    conditions = previous.get("conditions", []) if previous else []
    old = next((c for c in conditions if c["type"] == "Ready"), None)
    if result.reason == "CoordinatorDegraded":
        phase = "Degraded"
    elif result.reason == "WorkersRegistered":
        phase = "Ready"
    elif result.reason == "Upgrading":
        phase = "Upgrading"
    else:
        phase = "Blocked" if result.reason == "Blocked" else "Pending"
    value = "True" if phase in ("Ready", "Degraded") else "False"
    transition = datetime.now(UTC).isoformat(timespec="seconds")
    if old and old["status"] == value:
        transition = old["lastTransitionTime"]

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
            {
                "type": "Ready",
                "status": value,
                "reason": result.reason,
                "message": result.message,
                "observedGeneration": meta.generation,
                "lastTransitionTime": transition,
            }
        ],
    }
    if result.upgrade:
        status["upgrade"] = result.upgrade.model_dump(by_alias=True)
    elif result.reason == "Blocked" and previous and previous.get("upgrade"):
        status["upgrade"] = {**previous["upgrade"], "stableSince": None, "fingerprint": None}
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


async def sync_cluster(
    client: AsyncClient,
    meta: ClusterMetadata,
    spec: ClusterSpec,
    previous: Progress | None = None,
    activated: Fleet | None = None,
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
    sets = []
    async for obj in client.list(
        StatefulSet, namespace=namespace, labels={**labels(name, "worker")}
    ):
        if not owned_by(obj, meta.uid):
            raise Blocked("Worker StatefulSet belongs to another owner")
        sets.append(Revision.read(obj))
    revision, source = select_revision(sets, spec.worker)
    target = None
    for manifest in resources(meta, spec, revision):
        obj = await ensure(client, meta, manifest)
        if not isinstance(obj, StatefulSet) or not obj.metadata:
            continue
        if REVISION in (obj.metadata.labels or {}):
            target = Revision.read(obj)
            continue
        # Gate cold start only. A failed coordinator must not hide the health
        # of an existing Worker fleet or prevent probing the surviving peer.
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

    pods = [
        pod
        async for pod in client.list(Pod, namespace=namespace, labels={**labels(name, "worker")})
    ]
    observed = await observe_workers(pods, target.uid, desired, endpoints)
    new = ready_fleet([p for p in pods if owned_by(p, target.uid)])
    progress = Progress.resume(source, target, previous) if source else None
    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=4)) as session:
        peers = Peers(session, spec.worker)
        try:
            if not source or not progress:
                # Only probe new or restarted containers during steady state.
                pending = [
                    ip
                    for ip, identity in new.items()
                    if not activated or activated.get(ip) != identity
                ]
                await batch(pending, peers.activate)
                if activated is not None:
                    activated.clear()
                    activated.update(new)
                return observed
            if activated is not None:
                activated.clear()
            if source.terminating:
                progress.phase = "Cleaning"
                message = "Waiting for the old Worker StatefulSet to disappear"
            else:
                old = ready_fleet([p for p in pods if owned_by(p, source.uid)])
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
            if not progress:
                return replace(observed, reason="WaitingForWorkers", message=message)
            progress.reset_window()
            if progress.phase == "Cleaning":
                progress.phase = "Decommissioning"
    return replace(observed, reason="Upgrading", message=message, upgrade=progress)


async def observe_workers(
    pods: list[Pod], worker_uid: str, desired: int, endpoints: list[str]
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
        if owned_by(pod, worker_uid) and (failure := scheduling_failure(pod)):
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
        return await sync_cluster(
            client, meta, spec, Progress.model_validate(last) if last else None, activated
        )
    except Blocked as exc:
        return Observation("Blocked", str(exc))
    except ApiError as exc:
        if exc.status.code in (409, 429) or (exc.status.code or 0) >= 500:
            raise kopf.TemporaryError(str(exc), delay=3) from exc
        logger.error("Could not reconcile %s: %s", meta.name, exc)
        return Observation("Blocked", str(exc))


@kopf.on.create(GROUP, VERSION, PLURAL)
@kopf.on.resume(GROUP, VERSION, PLURAL)
@kopf.on.update(GROUP, VERSION, PLURAL, field="spec")
@kopf.timer(GROUP, VERSION, PLURAL, interval=5)
async def reconcile(
    name: str,
    namespace: str | None,
    uid: str,
    memo: kopf.Memo,
    patch: kopf.Patch,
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
            patch.status.update(status)
            if previous and previous.get("upgrade") and "upgrade" not in status:
                patch.status["upgrade"] = None
