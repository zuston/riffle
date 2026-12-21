"""Decide one safe step from a fresh StatefulSet, Pod and Coordinator snapshot."""

from dataclasses import dataclass, field
from typing import Literal

import grpc
from google.protobuf.empty_pb2 import Empty
from lightkube.resources.core_v1 import Pod

from models import Drain, WorkerSpec
from resources import URPC_PORT, WORKER_PORT
from uniffle_pb2 import SetWorkerDrainRequest
from uniffle_pb2_grpc import CoordinatorServerStub, ShuffleServerInternalStub


@dataclass(frozen=True)
class Membership:
    registered: set[str] = field(default_factory=set)
    available: set[str] = field(default_factory=set)
    draining: set[str] = field(default_factory=set)
    serving: bool = False


async def registered_servers(endpoint: str) -> Membership:
    async with grpc.aio.insecure_channel(endpoint) as channel:
        stub = CoordinatorServerStub(channel)
        servers = await stub.getShuffleServerList(Empty(), timeout=3)
        service = await stub.checkServiceAvailable(Empty(), timeout=3)
        return Membership(
            {server.id for server in servers.servers},
            set(servers.availableServerIds),
            set(servers.drainingServerIds),
            service.available,
        )


@dataclass(frozen=True)
class Worker:
    name: str
    uid: str
    node: str
    ip: str
    ready: bool
    version: str

    @classmethod
    def from_pod(cls, pod: Pod) -> "Worker":
        assert pod.metadata and pod.status
        return cls(
            pod.metadata.name or "",
            pod.metadata.uid or "",
            pod.spec.nodeName or "" if pod.spec else "",
            pod.status.podIP or "",
            any(c.type == "Ready" and c.status == "True" for c in pod.status.conditions or []),
            pod.metadata.resourceVersion or "",
        )

    @property
    def server_id(self) -> str:
        # Keep in sync with riffle-server/src/util.rs::generate_worker_uid.
        return f"{self.ip}-{WORKER_PORT}-{URPC_PORT}"

    async def set_drain(self, enabled: bool) -> int:
        host = f"[{self.ip}]" if ":" in self.ip else self.ip
        async with grpc.aio.insecure_channel(f"{host}:{WORKER_PORT}") as channel:
            response = await ShuffleServerInternalStub(channel).setWorkerDrain(
                SetWorkerDrainRequest(podUid=self.uid, draining=enabled), timeout=3
            )
            return response.activeApplications


type Reason = Literal[
    "StartingCoordinator",
    "CoordinatorUnavailable",
    "WorkersRegistered",
    "WaitingForWorkers",
    "WaitingForCapacity",
    "PreparingDrain",
    "Draining",
    "CancellingDrain",
    "Relocating",
    "ScalingDown",
    "Blocked",
]


@dataclass(frozen=True)
class Observation:
    reason: Reason
    message: str
    ready: int = 0
    registered: int = 0
    available: int = 0
    replicas: int = 0
    drain: Drain | None = None


@dataclass(frozen=True)
class Step:
    result: Observation
    operation: Literal["Wait", "Surge", "Cancel", "Drain", "ReplacePending"] = "Wait"
    target: Worker | None = None


def plan(
    name: str,
    replicas: int,
    spec: WorkerSpec,
    workers: dict[str, Worker],
    members: Membership,
    previous: Drain | None,
) -> Step:
    """Persist an intent before contacting a Worker. Never reuse it for another Pod UID."""
    desired = spec.replicas
    ids = {w.server_id for w in workers.values() if w.ip}
    counts = (
        sum(w.ready for w in workers.values()),
        len(ids & members.registered),
        len(ids & members.available & members.registered),
    )

    def observe(reason: Reason, message: str, drain: Drain | None = previous) -> Observation:
        return Observation(reason, message, *counts, replicas=len(workers), drain=drain)

    expected = [f"{name}-worker-{i}" for i in range(replicas)]
    if not expected or set(expected) != workers.keys():
        return Step(observe("WaitingForWorkers", "Waiting for StatefulSet Pods"))
    ordered = [workers[key] for key in expected]
    excluded = [w for w in ordered[:desired] if w.node in spec.excluded_nodes]

    # During a multi-step shrink the highest ordinal is the only removable one.
    # Reuse one extra Worker across all relocations before retiring it.
    target = None
    if replicas > desired:
        if replicas == desired + 1 and excluded and ordered[-1].node not in spec.excluded_nodes:
            target = excluded[0]
        else:
            target = ordered[-1]

    if previous:
        old = workers.get(previous["pod"])
        if not old or old.uid != previous["uid"]:
            return Step(observe("WaitingForWorkers", "Previous Worker was removed", None))
        action = "ScaleDown" if target == ordered[-1] else "Relocate"
        if old != target or previous["action"] != action:
            if not old.ip:
                return Step(observe("WaitingForWorkers", f"Waiting to cancel drain of {old.name}"))
            return Step(observe("CancellingDrain", f"Restoring {old.name}"), "Cancel", old)

    def usable(w: Worker) -> bool:
        return (
            w.ready
            and bool(w.ip and w.node)
            and w.server_id in members.registered
            and w.server_id in members.available
            and w.server_id not in members.draining
        )

    if target is None:
        if excluded:
            return Step(observe("WaitingForCapacity", "Adding one temporary Worker"), "Surge")
        if replicas == desired and all(map(usable, ordered)) and members.serving:
            return Step(observe("WorkersRegistered", "All workers ready and available"))
        return Step(
            observe(
                "WaitingForWorkers",
                f"Desired {desired}, ready {counts[0]}, registered {counts[1]}, available {counts[2]}",
            )
        )

    if not members.serving or not all(usable(w) for w in ordered if w != target):
        return Step(
            observe("WaitingForCapacity", "Waiting for the other Workers to accept assignments")
        )
    if not (
        target.ready
        and target.uid
        and target.node
        and target.ip
        and target.server_id in members.registered
    ):
        return Step(observe("WaitingForWorkers", f"Waiting for {target.name} to register"))
    if previous is None:
        intent = Drain(
            action="ScaleDown" if target == ordered[-1] else "Relocate",
            pod=target.name,
            uid=target.uid,
        )
        return Step(observe("PreparingDrain", f"Preparing to drain {target.name}", intent))
    return Step(observe("Draining", f"Draining {target.name}"), "Drain", target)
