"""Worker lifecycle RPCs and safe decommission for a set of Workers of any size."""

import asyncio
import hashlib
import json
import re
from collections.abc import Awaitable, Callable
from datetime import datetime
from typing import Literal
from uuid import uuid4

import aiohttp
import grpc
from lightkube.resources.core_v1 import Pod
from pydantic import BaseModel, ConfigDict, TypeAdapter
from pydantic.alias_generators import to_camel

from models import WorkerSpec
from resources import COORDINATOR_HTTP_PORT, HTTP_PORT, URPC_PORT, WORKER_PORT
from uniffle_pb2 import CancelDecommissionRequest, DecommissionRequest
from uniffle_pb2_grpc import ShuffleServerInternalStub

# Quiet time must be continuously observed by one operator process.
OBSERVER = uuid4().hex


class Blocked(Exception):
    """Refuse an unsafe mutation. Periodic reconciliation will check again."""


def seconds(duration: str) -> float:
    amount, unit = re.split("(?=[a-z])", duration, maxsplit=1)
    return int(amount) * {"ms": 0.001, "s": 1, "min": 60, "h": 3600, "d": 86400}[unit]


class DecommissionProgress(BaseModel):
    model_config = ConfigDict(strict=True, alias_generator=to_camel, populate_by_name=True)
    decommission_started_at: str | None = None
    stable_since: str | None = None
    last_sample: str | None = None
    fingerprint: str | None = None
    decommissioned_workers: int = 0
    remaining_app_registrations: int | None = None

    def reset_window(self) -> None:
        self.fingerprint = self.stable_since = self.last_sample = None

    def quiet(self, fingerprint: str, now: datetime, period: str) -> bool:
        if (
            self.fingerprint != fingerprint
            or not self.stable_since
            or not self.last_sample
            or (now - datetime.fromisoformat(self.last_sample)).total_seconds() > 30
        ):
            self.stable_since = now.isoformat()
        self.last_sample = now.isoformat()
        self.fingerprint = fingerprint
        return (now - datetime.fromisoformat(self.stable_since)).total_seconds() >= seconds(period)


type WorkerState = Literal[
    "ACTIVE", "HEALTHY", "CANCEL_DECOMMISSION", "UNHEALTHY", "DECOMMISSIONING", "DECOMMISSIONED"
]


class WorkerStatus(BaseModel):
    model_config = ConfigDict(strict=True)
    state: WorkerState
    active_applications: int
    inflight_requests: int
    received_bytes: int
    read_bytes: int
    safe_to_delete: bool

    @property
    def finished(self) -> bool:
        return (
            self.state == "DECOMMISSIONED"
            and self.safe_to_delete
            and self.active_applications == self.inflight_requests == 0
        )


class Registration(BaseModel):
    model_config = ConfigDict(strict=True)
    id: str
    status: str
    available: bool
    last_heartbeat_age_ms: int


WORKER_STATE = TypeAdapter(WorkerState)
REGISTRATIONS = TypeAdapter(list[Registration])
type View = dict[str, Registration]
type Fleet = dict[str, tuple[str, int]]  # Ready Pod IP -> (Pod UID, container restarts)


def ready_fleet(pods: list[Pod]) -> Fleet:
    return {
        pod.status.podIP: (
            pod.metadata.uid,
            sum(c.restartCount for c in pod.status.containerStatuses or []),
        )
        for pod in pods
        if pod.metadata
        and pod.metadata.uid
        and not pod.metadata.deletionTimestamp
        and pod.status
        and pod.status.podIP
        and any(c.type == "Ready" and c.status == "True" for c in pod.status.conditions or [])
    }


def never_started(pods: list[Pod]) -> list[str]:
    """Only a pending Pod with no Worker container history can skip decommission."""
    pending = []
    for pod in pods:
        meta, status = pod.metadata, pod.status
        if (
            not meta
            or not meta.uid
            or meta.deletionTimestamp
            or not status
            or status.phase != "Pending"
        ):
            continue
        if not status.podIP and not status.containerStatuses:
            pending.append(meta.uid)
            continue
        for container in status.containerStatuses or []:
            if (
                container.name == "worker"
                and not container.containerID
                and not container.restartCount
                and container.state
                and container.state.waiting
                and (not container.lastState or not container.lastState.terminated)
            ):
                pending.append(meta.uid)
                break
    return sorted(pending)


def worker_id(ip: str) -> str:
    return f"{ip}-{WORKER_PORT}-{URPC_PORT}"


async def batch[T](ips: list[str], fn: Callable[[str], Awaitable[T]]) -> dict[str, T]:
    results = await asyncio.gather(*(fn(ip) for ip in ips), return_exceptions=True)
    values: dict[str, T] = {}
    for ip, item in zip(ips, results, strict=True):
        if isinstance(item, BaseException):
            raise item
        values[ip] = item
    return values


class Peers:
    def __init__(self, session: aiohttp.ClientSession, worker: WorkerSpec) -> None:
        self.session = session
        self.limit = asyncio.Semaphore(32)
        self.max_age_ms = self.heartbeat_limit(worker.config.get("heartbeat_interval_seconds"))
        self.source_limits: dict[str, int] = {}

    @staticmethod
    def heartbeat_limit(interval: object) -> int:
        return max(15000, 3000 * interval) if isinstance(interval, int) else 15000

    async def get(self, url: str) -> str:
        async with self.limit, self.session.get(url, allow_redirects=False) as response:
            if response.status != 200:
                raise Blocked(f"{url} returned HTTP {response.status}")
            return await response.text()

    async def registrations(self, host: str) -> View:
        data = await self.get(f"http://{host}:{COORDINATOR_HTTP_PORT}/workers")
        return {
            r.id: r
            for r in REGISTRATIONS.validate_json(data)
            if r.last_heartbeat_age_ms <= self.source_limits.get(r.id, self.max_age_ms)
        }

    async def status(self, ip: str) -> WorkerStatus:
        data = await self.get(f"http://{ip}:{HTTP_PORT}/admin?get_state=detail")
        return WorkerStatus.model_validate_json(data)

    async def set_state(self, ip: str, state: Literal["ACTIVE", "UNHEALTHY"]) -> None:
        if await self.get(f"http://{ip}:{HTTP_PORT}/admin?update_state={state}") != "OK":
            raise Blocked(f"Could not set Worker {ip} to {state}")

    async def exclude(self, ip: str) -> None:
        await self.set_state(ip, "UNHEALTHY")

    async def activate(self, ip: str, *, revert: bool = False) -> bool:
        """Return True if already serving. After a change, wait for fresh heartbeats."""
        data = await self.get(f"http://{ip}:{HTTP_PORT}/admin?get_state")
        state = WORKER_STATE.validate_python(data.strip())
        if state == "UNHEALTHY":
            await self.set_state(ip, "ACTIVE")
        elif state in ("DECOMMISSIONING", "DECOMMISSIONED") and revert:
            await self.decommission(ip, cancel=True)
        return state in ("ACTIVE", "HEALTHY", "CANCEL_DECOMMISSION")

    async def decommission(self, ip: str, *, cancel: bool = False) -> None:
        async with self.limit, grpc.aio.insecure_channel(f"{ip}:{WORKER_PORT}") as channel:
            stub = ShuffleServerInternalStub(channel)
            if cancel:
                result = await stub.cancelDecommission(CancelDecommissionRequest(), timeout=3)
            else:
                result = await stub.decommission(DecommissionRequest(), timeout=3)
            if result.status != 0:
                raise Blocked(f"Worker {ip} rejected decommission operation: {result.retMsg}")


async def activate_workers(
    peers: Peers,
    retained: Fleet,
    activated: Fleet | None,
    restoring: set[str] | frozenset[str] = frozenset(),
) -> bool:
    """Probe new and restarted containers. Forget outgoing Workers before exclusion."""
    pending = [
        ip
        for ip, identity in retained.items()
        if not activated or activated.get(ip) != identity or ip in restoring
    ]
    active = await batch(pending, lambda ip: peers.activate(ip, revert=ip in restoring))
    if activated is not None:
        activated.clear()
        activated.update({ip: ident for ip, ident in retained.items() if active.get(ip, True)})
    return all(active.values())


type DecommissionPhase = Literal["Switching", "Decommissioning", "Cleaning"]


async def decommission_workers(
    peers: Peers,
    views: list[View],
    outgoing: Fleet,
    retained: Fleet,
    skipped: list[str],
    progress: DecommissionProgress,
    now: datetime,
    stable_period: str,
) -> tuple[DecommissionPhase, str]:
    """Exclude before decommissioning, then require fresh evidence of idleness across all peers."""

    def wait(phase: DecommissionPhase, message: str) -> tuple[DecommissionPhase, str]:
        progress.reset_window()
        return phase, message

    if not views or not all(worker_id(ip) in view for ip in outgoing for view in views):
        return wait("Switching", "Waiting for every Coordinator to register all outgoing Workers")

    statuses = await batch(list(outgoing), peers.status)
    progress.decommissioned_workers = sum(s.finished for s in statuses.values())
    progress.remaining_app_registrations = sum(s.active_applications for s in statuses.values())
    if not progress.decommission_started_at:
        progress.decommission_started_at = now.isoformat()
    serving = [
        ip for ip, s in statuses.items() if s.state in ("ACTIVE", "HEALTHY", "CANCEL_DECOMMISSION")
    ]
    if serving:
        await batch(serving, peers.exclude)
        return wait("Switching", "Excluding outgoing Workers from new assignments")
    # Wait for every Coordinator to stop assigning work before starting decommission.
    old_views = [view[worker_id(ip)] for ip in outgoing for view in views]
    if any(
        r.available or r.status not in ("UNHEALTHY", "DECOMMISSIONING", "DECOMMISSIONED")
        for r in old_views
    ):
        return wait("Switching", "Waiting for all Coordinators to confirm exclusion")

    pending = [ip for ip, s in statuses.items() if s.state == "UNHEALTHY"]
    if pending:
        await batch(pending, peers.decommission)
        return wait("Decommissioning", "Requested graceful decommission of Workers")
    if progress.decommissioned_workers != len(outgoing) or any(
        r.status != "DECOMMISSIONED" for r in old_views
    ):
        return wait(
            "Decommissioning",
            f"Waiting for Workers, {progress.remaining_app_registrations} application registrations remain",
        )

    sample = {ip: (s.received_bytes, s.read_bytes) for ip, s in statuses.items()}
    fingerprint = hashlib.sha256(
        json.dumps([OBSERVER, outgoing, retained, skipped, sample], sort_keys=True).encode()
    ).hexdigest()
    if not progress.quiet(fingerprint, now, stable_period):
        return "Decommissioning", f"Verifying zero traffic for {stable_period}"
    return "Cleaning", "All outgoing Workers safely decommissioned"
