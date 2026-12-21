"""Namespace-scoped RiffleCluster controller."""

import asyncio
import logging
import os
from dataclasses import replace
from datetime import UTC, datetime

import grpc
import kopf
from lightkube import ApiError, AsyncClient
from lightkube.core.resource import NamespacedResource
from lightkube.generic_resource import create_namespaced_resource
from lightkube.models.meta_v1 import DeleteOptions, ObjectMeta, OwnerReference, Preconditions
from lightkube.resources.apps_v1 import Deployment, StatefulSet
from lightkube.resources.core_v1 import Pod, PodEviction
from pydantic import ValidationError

from maintenance import Membership, Observation, Step, Worker, plan, registered_servers
from models import ClusterMetadata, ClusterSpec, ClusterStatus, Drain, HostPathDisk
from resources import (
    ManagedResource,
    coordinator_endpoint,
    labels,
    resources,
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
        # Only the explicit post-drain step can lower replicas, including surge cleanup.
        desired.spec.replicas = max(current.spec.replicas or 0, desired.spec.replicas or 0)
    # Claim only our declared fields, on the exact version we checked above.
    meta.resourceVersion = current.metadata.resourceVersion
    return await client.apply(desired, force=True)


def owned_workers(pods: list[Pod], uid: str) -> dict[str, Worker]:
    return {
        pod.metadata.name: Worker.from_pod(pod)
        for pod in pods
        if pod.metadata
        and pod.metadata.name
        and pod.metadata.uid
        and pod.status
        and not pod.metadata.deletionTimestamp
        and owned_by(pod, uid)
    }


async def check_generation(client: AsyncClient, meta: ClusterMetadata) -> None:
    current = await client.get(Cluster, meta.name, namespace=meta.namespace)
    if (
        current["metadata"].get("deletionTimestamp")
        or current["metadata"]["uid"] != meta.uid
        or current["metadata"]["generation"] != meta.generation
    ):
        raise kopf.TemporaryError("RiffleCluster changed during maintenance", delay=1)


async def apply_step(
    client: AsyncClient, meta: ClusterMetadata, sts: StatefulSet, members: Membership, step: Step
) -> Observation:
    result, target = step.result, step.target
    if step.operation == "Wait":
        return result
    assert sts.metadata and sts.metadata.name and sts.metadata.resourceVersion and sts.spec.replicas
    namespace = meta.namespace
    name, version, replicas = sts.metadata.name, sts.metadata.resourceVersion, sts.spec.replicas

    async def resize(delta: int) -> None:
        await client.patch(
            StatefulSet,
            name,
            {
                "metadata": {"resourceVersion": version},
                "spec": {"replicas": replicas + delta},
            },
            namespace=namespace,
        )

    await check_generation(client, meta)
    if step.operation == "Surge":
        await resize(1)
        return result
    assert target
    if step.operation != "ReplacePending":
        try:
            active = await target.set_drain(step.operation == "Drain")
        except grpc.aio.AioRpcError as exc:
            return replace(
                result,
                reason="Blocked",
                message=f"{target.name} drain RPC failed: {exc.code().name}",
            )
        if step.operation == "Cancel":
            return replace(result, drain=None)
        assert result.drain
        result = replace(result, drain={**result.drain, "activeApplications": active})
        if (
            active
            or target.server_id not in members.draining
            or target.server_id in members.available
        ):
            return replace(
                result,
                message=f"{target.name}: {active} active applications, "
                f"drain acknowledged: {target.server_id in members.draining}",
            )

    # The Worker may have been replaced while waiting for its RPC.
    pod = await client.get(Pod, target.name, namespace=namespace)
    if (
        not pod.metadata
        or pod.metadata.uid != target.uid
        or pod.metadata.deletionTimestamp
        or pod.metadata.resourceVersion != target.version
        or not owned_by(pod, sts.metadata.uid or "")
    ):
        raise kopf.TemporaryError("Worker changed during maintenance", delay=2)
    await check_generation(client, meta)
    if step.operation == "Drain" and result.drain and result.drain["action"] == "ScaleDown":
        await resize(-1)
        return replace(result, reason="ScalingDown", message=f"Retiring {target.name}", drain=None)

    eviction = PodEviction(
        metadata=ObjectMeta(name=target.name, namespace=namespace),
        deleteOptions=DeleteOptions(
            preconditions=Preconditions(uid=target.uid, resourceVersion=target.version)
        ),
    )
    try:
        await client.create(eviction, name=target.name, namespace=namespace)
    except ApiError as exc:
        if exc.status.code != 429:
            raise
        return replace(
            result,
            reason="Blocked",
            message=f"Eviction deferred for {target.name}: {exc.status.message}",
        )
    return replace(
        result,
        reason="Relocating",
        message=f"Replacing {target.name}",
        drain=result.drain if step.operation == "ReplacePending" else None,
    )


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
    status: ClusterStatus = {
        "observedGeneration": meta.generation,
        "phase": "Ready" if success else ("Blocked" if result.reason == "Blocked" else "Pending"),
        "coordinatorEndpoint": coordinator_endpoint(meta.name),
        "replicas": result.replicas,
        "readyReplicas": result.ready,
        "registeredReplicas": result.registered,
        "availableReplicas": result.available,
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
    if result.drain:
        status["drain"] = result.drain
    return status


async def sync_cluster(
    client: AsyncClient, meta: ClusterMetadata, spec: ClusterSpec, previous: Drain | None = None
) -> Observation:
    name, namespace = meta.name, meta.namespace
    allowed_paths = os.environ.get("RIFFLE_HOST_PATHS", "").split(",")
    for disk in spec.worker.disks or []:
        if isinstance(disk, HostPathDisk) and disk.path not in allowed_paths:
            raise Blocked(f"Directory {disk.path} is not in the operator's RIFFLE_HOST_PATHS")
    sts = None
    for manifest in resources(meta, spec):
        obj = await ensure(client, meta, manifest)
        if isinstance(obj, Deployment) and not (obj.status and obj.status.readyReplicas):
            return Observation(
                "StartingCoordinator", "Waiting for the coordinator gRPC listener", drain=previous
            )
        if isinstance(obj, StatefulSet) and obj.metadata:
            sts = obj
    if not sts or not sts.metadata or not sts.metadata.uid or not sts.spec.replicas:
        raise Blocked("Worker StatefulSet missing UID or replicas")

    pods = [
        pod
        async for pod in client.list(Pod, namespace=namespace, labels={**labels(name, "worker")})
    ]
    workers = owned_workers(pods, sts.metadata.uid)
    try:
        members = await registered_servers(coordinator_endpoint(name))
    except grpc.aio.AioRpcError as exc:
        return Observation(
            "CoordinatorUnavailable",
            f"Coordinator RPC failed: {exc.code().name}",
            sum(w.ready for w in workers.values()),
            replicas=len(workers),
            drain=previous,
        )
    step = plan(name, sts.spec.replicas, spec.worker, workers, members, previous)
    # OnDelete leaves an unbound Pod on its old scheduling rules after a spec change.
    # Evict only never-scheduled, stale revisions, with a binding race precondition.
    if (
        sts.status
        and sts.status.observedGeneration == sts.metadata.generation
        and sts.status.updateRevision
    ):
        for pod in pods:
            if not pod.metadata or not pod.metadata.name or not pod.metadata.labels:
                continue
            worker = workers.get(pod.metadata.name)
            if (
                worker
                and not worker.node
                and not worker.ip
                and pod.status
                and pod.status.phase == "Pending"
                and pod.metadata.labels.get("controller-revision-hash") != sts.status.updateRevision
            ):
                step = Step(step.result, "ReplacePending", worker)
                break
    return await apply_step(client, meta, sts, members, step)


async def reconcile_spec(
    client: AsyncClient,
    meta: ClusterMetadata,
    raw_spec: object,
    logger: kopf.Logger,
    previous: Drain | None = None,
) -> Observation:
    """Validate the untrusted API payload before touching any child resources."""
    try:
        spec = ClusterSpec.model_validate(raw_spec)
    except ValidationError as exc:
        error = exc.errors(include_input=False, include_url=False)[0]
        path = ".".join(["spec", *map(str, error["loc"])])
        return Observation("Blocked", f"{path}: {error['msg']}", drain=previous)

    try:
        return await sync_cluster(client, meta, spec, previous)
    except Blocked as exc:
        return Observation("Blocked", str(exc), drain=previous)
    except ApiError as exc:
        if exc.status.code in (409, 429) or (exc.status.code or 0) >= 500:
            raise kopf.TemporaryError(str(exc), delay=3) from exc
        logger.error("Could not reconcile %s: %s", meta.name, exc)
        return Observation("Blocked", str(exc), drain=previous)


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
        previous: ClusterStatus | None = cluster.get("status")
        result = await reconcile_spec(
            client, meta, cluster.get("spec"), logger, previous.get("drain") if previous else None
        )
        status = status_for(meta, result, previous)
        if status != previous:
            patch.status.update(status)
            if previous and "drain" in previous and "drain" not in status:
                patch.status["drain"] = None
