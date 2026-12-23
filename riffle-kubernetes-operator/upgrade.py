"""Blue-green Worker upgrades. Only retire a whole revision after a quiet period."""

import asyncio
import hashlib
import json
import re
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Literal

import aiohttp
import grpc
from lightkube.resources.apps_v1 import StatefulSet
from lightkube.resources.core_v1 import Pod
from pydantic import BaseModel, ConfigDict, TypeAdapter
from pydantic.alias_generators import to_camel

from models import UpgradeSettings, WorkerSpec
from resources import COORDINATOR_HTTP_PORT, HTTP_PORT, REVISION, URPC_PORT, WORKER_PORT
from uniffle_pb2 import CancelDecommissionRequest, DecommissionRequest
from uniffle_pb2_grpc import ShuffleServerInternalStub


class Blocked(Exception):
    """Refuse an unsafe mutation. Periodic reconciliation will check again."""


def seconds(duration: str) -> float:
    amount, unit = re.split("(?=[a-z])", duration, maxsplit=1)
    return int(amount) * {"ms": 0.001, "s": 1, "min": 60, "h": 3600, "d": 86400}[unit]


@dataclass(frozen=True)
class Revision:
    name: str
    uid: str
    number: int
    image: str
    replicas: int
    terminating: bool

    @classmethod
    def read(cls, obj: StatefulSet) -> "Revision":
        meta = obj.metadata
        image = obj.spec.template.spec.containers[0].image if obj.spec.template.spec else None
        if not meta or not meta.uid or not meta.name or not image:
            raise Blocked("Incomplete Worker StatefulSet")
        label = (meta.labels or {}).get(REVISION, "")
        if not re.fullmatch("[1-9][0-9]*", label):
            raise Blocked(f"Unversioned Worker StatefulSet/{meta.name}")
        return cls(
            meta.name,
            meta.uid,
            int(label),
            image,
            obj.spec.replicas or 0,
            bool(meta.deletionTimestamp),
        )


def select_revision(sets: list[Revision], worker: WorkerSpec) -> tuple[int, Revision | None]:
    """Derive the upgrade direction from live objects, including after a restart or revert."""
    if not sets:
        return 1, None
    if len(sets) > 2 or len({s.number for s in sets}) != len(sets):
        raise Blocked("Expected at most two distinct Worker revisions")
    matches = [s for s in sets if s.image == worker.image]
    if len(matches) > 1 or (len(sets) == 2 and not matches):
        raise Blocked("Finish or revert the current Worker upgrade before starting another")
    target = matches[0].number if matches else sets[0].number + 1
    source = next((s for s in sets if s.number != target), None)
    if source and any(s.replicas != worker.replicas for s in sets):
        raise Blocked("Cannot change Worker count during a blue-green upgrade")
    return target, source


class Progress(BaseModel):
    model_config = ConfigDict(strict=True, alias_generator=to_camel, populate_by_name=True)
    from_image: str
    to_image: str
    from_uid: str
    to_uid: str
    phase: Literal["Provisioning", "Switching", "Decommissioning", "Cleaning", "Paused"] = (
        "Provisioning"
    )
    started_at: str
    decommission_started_at: str | None = None
    stable_since: str | None = None
    last_sample: str | None = None
    fingerprint: str | None = None
    decommissioned_workers: int = 0
    remaining_app_registrations: int | None = None
    reverting: bool = False

    @classmethod
    def resume(cls, source: Revision, target: Revision, previous: "Progress | None") -> "Progress":
        if previous and previous.from_uid == source.uid and previous.to_uid == target.uid:
            return previous
        return cls(
            from_image=source.image,
            to_image=target.image,
            from_uid=source.uid,
            to_uid=target.uid,
            started_at=datetime.now(UTC).isoformat(),
            reverting=bool(previous and previous.from_uid == target.uid),
        )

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


class WorkerStatus(BaseModel):
    model_config = ConfigDict(strict=True)
    state: Literal[
        "ACTIVE", "HEALTHY", "CANCEL_DECOMMISSION", "UNHEALTHY", "DECOMMISSIONING", "DECOMMISSIONED"
    ]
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
        interval = worker.config.get("heartbeat_interval_seconds")
        self.max_age_ms = max(15000, 3000 * interval) if isinstance(interval, int) else 15000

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
            if r.last_heartbeat_age_ms <= self.max_age_ms
        }

    async def status(self, ip: str) -> WorkerStatus:
        data = await self.get(f"http://{ip}:{HTTP_PORT}/decommission")
        return WorkerStatus.model_validate_json(data)

    async def set_state(self, ip: str, state: Literal["ACTIVE", "UNHEALTHY"]) -> None:
        if await self.get(f"http://{ip}:{HTTP_PORT}/admin?update_state={state}") != "OK":
            raise Blocked(f"Could not set Worker {ip} to {state}")

    async def exclude(self, ip: str) -> None:
        await self.set_state(ip, "UNHEALTHY")

    async def activate(self, ip: str, *, revert: bool = False) -> None:
        state = (await self.status(ip)).state
        if state == "UNHEALTHY":
            await self.set_state(ip, "ACTIVE")
        elif state in ("DECOMMISSIONING", "DECOMMISSIONED") and revert:
            await self.decommission(ip, cancel=True)

    async def decommission(self, ip: str, *, cancel: bool = False) -> None:
        async with self.limit, grpc.aio.insecure_channel(f"{ip}:{WORKER_PORT}") as channel:
            stub = ShuffleServerInternalStub(channel)
            if cancel:
                result = await stub.cancelDecommission(CancelDecommissionRequest(), timeout=3)
            else:
                result = await stub.decommission(DecommissionRequest(), timeout=3)
            if result.status != 0:
                raise Blocked(f"Worker {ip} rejected decommission operation: {result.retMsg}")


async def advance(
    peers: Peers,
    hosts: list[str],
    old: Fleet,
    new: Fleet,
    count: int,
    settings: UpgradeSettings,
    progress: Progress,
    now: datetime,
    *,
    quorum_ready: bool,
) -> str:
    """One idempotent step. A failed check invalidates all prior quiet time."""

    def wait(message: str) -> str:
        progress.reset_window()
        return message

    started = progress.decommission_started_at or progress.started_at
    timeout = (
        settings.decommission_timeout
        if progress.decommission_started_at
        else settings.startup_timeout
    )
    if (now - datetime.fromisoformat(started)).total_seconds() >= seconds(timeout):
        progress.phase = "Paused"
        return wait(
            f"Timeout after {timeout}. Both revisions retained. Extend the timeout or revert the image."
        )

    progress.phase = "Decommissioning" if progress.decommission_started_at else "Provisioning"
    if len(new) != count or set(new) & set(old):
        return wait(f"Waiting for new Workers: {len(new)}/{count} ready")

    views = (await batch(hosts, peers.registrations)).values()
    if not views or not all(worker_id(ip) in view for ip in new for view in views):
        return wait("Waiting for all Coordinators to register every new Worker")

    # The initial UNHEALTHY state prevents a partially provisioned fleet serving traffic.
    if not all(
        view[worker_id(ip)].status == "ACTIVE" and view[worker_id(ip)].available
        for ip in new
        for view in views
    ):
        await batch(list(new), lambda ip: peers.activate(ip, revert=progress.reverting))
        return wait("Waiting for every new Worker to be assignable on all Coordinators")

    if not quorum_ready:
        return wait("Waiting for all Coordinator gRPC services to serve the new revision")
    if len(old) != count or not all(worker_id(ip) in view for ip in old for view in views):
        return wait("Cannot verify every old Worker, retaining the entire revision")

    statuses = await batch(list(old), peers.status)
    progress.decommissioned_workers = sum(s.finished for s in statuses.values())
    progress.remaining_app_registrations = sum(s.active_applications for s in statuses.values())
    if not progress.decommission_started_at:
        progress.decommission_started_at = now.isoformat()
    progress.phase = "Switching"
    serving = [
        ip for ip, s in statuses.items() if s.state in ("ACTIVE", "HEALTHY", "CANCEL_DECOMMISSION")
    ]
    if serving:
        await batch(serving, peers.exclude)
        return wait("Excluding old Workers from new assignments")
    # Wait for the last heartbeat on every peer before refusing registrations.
    old_views = [view[worker_id(ip)] for ip in old for view in views]
    if any(
        r.available or r.status not in ("UNHEALTHY", "DECOMMISSIONING", "DECOMMISSIONED")
        for r in old_views
    ):
        return wait("Waiting for all Coordinators to exclude old Workers")

    progress.phase = "Decommissioning"
    pending = [ip for ip, s in statuses.items() if s.state == "UNHEALTHY"]
    if pending:
        await batch(pending, peers.decommission)
        return wait("Requested graceful decommission of old Workers")
    if progress.decommissioned_workers != count or any(
        r.status != "DECOMMISSIONED" for r in old_views
    ):
        return wait(
            f"Waiting for old Workers, {progress.remaining_app_registrations} application registrations remain"
        )

    sample = {ip: (s.received_bytes, s.read_bytes) for ip, s in statuses.items()}
    fingerprint = hashlib.sha256(
        json.dumps([old, new, sample], sort_keys=True).encode()
    ).hexdigest()
    if not progress.quiet(fingerprint, now, settings.stable_period):
        return f"Verifying zero traffic for {settings.stable_period}"
    progress.phase = "Cleaning"
    return "All old Workers safely decommissioned"
