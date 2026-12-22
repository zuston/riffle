"""Namespace-scoped RiffleCluster controller."""

import asyncio
import logging
import os
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Literal

import grpc
import kopf
from google.protobuf.empty_pb2 import Empty
from lightkube import ApiError, AsyncClient
from lightkube.core.resource import NamespacedResource
from lightkube.generic_resource import create_namespaced_resource
from lightkube.models.meta_v1 import OwnerReference
from lightkube.resources.apps_v1 import Deployment, StatefulSet
from lightkube.resources.core_v1 import Pod
from pydantic import ValidationError

from models import ClusterMetadata, ClusterSpec, ClusterStatus, HostPathDisk
from resources import (
    URPC_PORT,
    WORKER_PORT,
    ManagedResource,
    coordinator_endpoint,
    labels,
    resources,
)
from uniffle_pb2_grpc import CoordinatorServerStub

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


class Blocked(Exception):
    """Refuse an unsafe mutation. Periodic reconciliation will check again."""


async def get_or_none[T: NamespacedResource](
    client: AsyncClient, kind: type[T], name: str, namespace: str
) -> T | None:
    try:
        return await client.get(kind, name, namespace=namespace)
    except ApiError as exc:
        if exc.status.code != 404:
            raise
        return None


def owned_by(obj: ManagedResource | Pod, uid: str) -> bool:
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
            raise Blocked(
                f"Refusing to shrink StatefulSet/{meta.name} before safe draining is available"
            )
    # Claim only our declared fields, on the exact version we checked above.
    meta.resourceVersion = current.metadata.resourceVersion
    return await client.apply(desired, force=True)


async def registered_servers(endpoint: str) -> tuple[set[str], bool]:
    async with grpc.aio.insecure_channel(endpoint) as channel:
        stub = CoordinatorServerStub(channel)
        servers = await stub.getShuffleServerList(Empty(), timeout=3)
        service = await stub.checkServiceAvailable(Empty(), timeout=3)
        return {server.id for server in servers.servers}, service.available


def worker_counts(pods: list[Pod], owner_uid: str, registered: set[str]) -> tuple[int, int, int]:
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
            worker_ids.add(f"{pod.status.podIP}-{WORKER_PORT}-{URPC_PORT}")
    return replicas, ready, len(worker_ids & registered)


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


@dataclass(frozen=True)
class Observation:
    reason: Literal[
        "StartingCoordinator",
        "CoordinatorUnavailable",
        "WorkersRegistered",
        "WaitingForWorkers",
        "Unschedulable",
        "Blocked",
    ]
    message: str
    ready: int = 0
    registered: int = 0
    replicas: int = 0


def status_for(
    meta: ClusterMetadata, result: Observation, previous: ClusterStatus | None
) -> ClusterStatus:
    conditions = previous.get("conditions", []) if previous else []
    old = next((c for c in conditions if c["type"] == "Ready"), None)
    success = result.reason == "WorkersRegistered"
    value = "True" if success else "False"
    transition = datetime.now(UTC).isoformat(timespec="seconds")
    if old and old["status"] == value:
        transition = old["lastTransitionTime"]
    return {
        "observedGeneration": meta.generation,
        "phase": "Ready" if success else ("Blocked" if result.reason == "Blocked" else "Pending"),
        "coordinatorEndpoint": coordinator_endpoint(meta.name),
        "replicas": result.replicas,
        "readyReplicas": result.ready,
        "registeredReplicas": result.registered,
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


async def sync_cluster(
    client: AsyncClient, meta: ClusterMetadata, spec: ClusterSpec
) -> Observation:
    name, namespace = meta.name, meta.namespace
    desired = spec.worker.replicas
    allowed_paths = os.environ.get("RIFFLE_HOST_PATHS", "").split(",")
    for disk in spec.worker.disks or []:
        if isinstance(disk, HostPathDisk) and disk.path not in allowed_paths:
            raise Blocked(f"Directory {disk.path} is not in the operator's RIFFLE_HOST_PATHS")
    worker_uid = None
    for manifest in resources(meta, spec):
        obj = await ensure(client, meta, manifest)
        if isinstance(obj, Deployment) and not (obj.status and obj.status.readyReplicas):
            async for pod in client.list(
                Pod, namespace=namespace, labels={**labels(name, "coordinator")}
            ):
                if failure := scheduling_failure(pod):
                    return Observation("Unschedulable", failure)
            return Observation("StartingCoordinator", "Waiting for the coordinator gRPC listener")
        if isinstance(obj, StatefulSet) and obj.metadata:
            worker_uid = obj.metadata.uid
    if not worker_uid:
        raise Blocked("Worker StatefulSet missing UID")

    pods = [
        pod
        async for pod in client.list(Pod, namespace=namespace, labels={**labels(name, "worker")})
    ]
    try:
        servers, available = await registered_servers(coordinator_endpoint(name))
    except grpc.aio.AioRpcError as exc:
        replicas, ready, _ = worker_counts(pods, worker_uid, set())
        return Observation(
            "CoordinatorUnavailable",
            f"Coordinator RPC failed: {exc.code().name}",
            ready,
            replicas=replicas,
        )
    replicas, ready, registered = worker_counts(pods, worker_uid, servers)
    if ready == registered == desired and available:
        return Observation(
            "WorkersRegistered", "All workers ready and registered", ready, registered, replicas
        )
    for pod in pods:
        if owned_by(pod, worker_uid) and (failure := scheduling_failure(pod)):
            return Observation("Unschedulable", failure, ready, registered, replicas)
    return Observation(
        "WaitingForWorkers",
        f"Desired {desired}, ready {ready}, registered {registered}, service available {available}",
        ready,
        registered,
        replicas,
    )


async def reconcile_spec(
    client: AsyncClient, meta: ClusterMetadata, raw_spec: object, logger: kopf.Logger
) -> Observation:
    """Validate the untrusted API payload before touching any child resources."""
    try:
        spec = ClusterSpec.model_validate(raw_spec)
    except ValidationError as exc:
        error = exc.errors(include_input=False, include_url=False)[0]
        path = ".".join(["spec", *map(str, error["loc"])])
        return Observation("Blocked", f"{path}: {error['msg']}")

    try:
        return await sync_cluster(client, meta, spec)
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
@kopf.timer(GROUP, VERSION, PLURAL, interval=10)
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
        result = await reconcile_spec(client, meta, cluster.get("spec"), logger)
        previous = cluster.get("status")
        status = status_for(meta, result, previous)
        if status != previous:
            patch.status.update(status)
