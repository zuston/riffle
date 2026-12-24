"""Graceful scale-down of the highest ordinals in one Worker StatefulSet."""

from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Literal

from lightkube.resources.core_v1 import Pod

from decommission import (
    Blocked,
    DecommissionPhase,
    DecommissionProgress,
    Fleet,
    Peers,
    activate_workers,
    batch,
    decommission_workers,
    never_started,
    ready_fleet,
    seconds,
    worker_id,
)
from models import DecommissionSettings
from upgrade import Revision


class ScaleDown(DecommissionProgress):
    phase: DecommissionPhase | Literal["Preparing", "Restoring", "Paused"] = "Preparing"
    worker_uid: str
    from_replicas: int
    to_replicas: int
    # Persist before any RPC. A restart or another edit may race a partial exclusion.
    lowest_ordinal: int
    workers_to_remove: list[str]
    started_at: str

    def expired(self, settings: DecommissionSettings, now: datetime) -> bool:
        elapsed = (now - datetime.fromisoformat(self.started_at)).total_seconds()
        return not self.cancelling and elapsed >= seconds(settings.decommission_timeout)

    @property
    def cancelling(self) -> bool:
        return self.to_replicas >= self.from_replicas


def plan_scale_down(
    live: Revision | None, desired: int, previous: ScaleDown | None
) -> ScaleDown | None:
    """A changed target gets a fresh timeout and quiet period, even after a partial revert."""
    if previous:
        if not live or previous.worker_uid != live.uid or live.terminating:
            raise Blocked("Worker StatefulSet changed during scale-down")
        if previous.phase == "Cleaning":
            if desired != previous.to_replicas:
                raise Blocked("Wait for Worker scale-down cleanup before changing replicas")
            if live.replicas == desired:
                return previous  # The write succeeded, possibly before an operator restart.
        if live.replicas != previous.from_replicas:
            raise Blocked("Unexpected StatefulSet size during Worker scale-down")
        if previous.to_replicas == desired:
            return previous
    elif not live or live.replicas <= desired:
        return None

    return ScaleDown(
        worker_uid=live.uid,
        from_replicas=live.replicas,
        to_replicas=desired,
        lowest_ordinal=min(desired, previous.lowest_ordinal) if previous else desired,
        workers_to_remove=[f"{live.name}-{i}" for i in range(desired, live.replicas)],
        started_at=datetime.now(UTC).isoformat(),
    )


@dataclass(frozen=True)
class ScaleFleet:
    retained: Fleet
    outgoing: Fleet
    restoring: set[str]
    skipped: list[str]


def scale_fleet(name: str, pods: list[Pod], progress: ScaleDown) -> ScaleFleet:
    """Use the exact names Kubernetes will remove. Never substitute another ready Pod."""
    by_name = {p.metadata.name: p for p in pods if p.metadata}
    names = [f"{name}-{i}" for i in range(progress.from_replicas)]
    if len(pods) != len(names) or set(by_name) != set(names):
        raise Blocked("Waiting for the complete Worker StatefulSet before scaling down")
    ordered = [by_name[n] for n in names]
    keep = ordered[: progress.to_replicas]
    remove = ordered[progress.to_replicas :]
    retained, outgoing = ready_fleet(keep), ready_fleet(remove)
    skipped = never_started(remove)
    if (
        len(retained) != len(keep)
        or len(outgoing) + len(skipped) != len(remove)
        or retained.keys() & outgoing.keys()
    ):
        raise Blocked("Cannot safely identify all Workers for scale-down")
    restoring = set(ready_fleet(keep[progress.lowest_ordinal :]))
    return ScaleFleet(retained, outgoing, restoring, skipped)


async def advance_scale_down(
    peers: Peers,
    hosts: list[str],
    fleet: ScaleFleet,
    settings: DecommissionSettings,
    progress: ScaleDown,
    now: datetime,
    *,
    quorum_ready: bool,
    activated: Fleet | None = None,
) -> str | None:
    """None means all previously excluded Workers are back and cancellation is complete."""
    progress.phase = "Restoring" if fleet.restoring else "Preparing"
    # Coordinator heartbeats may still say ACTIVE after the last exclusion RPC.
    # Only cancel decommission for ordinals this operation could have excluded.
    active = await activate_workers(peers, fleet.retained, activated, fleet.restoring)
    if not hosts or not quorum_ready or not active:
        progress.reset_window()
        return "Waiting for the retained Workers and Coordinators to recover"

    views = list((await batch(hosts, peers.registrations)).values())
    for view in views:
        retained = [view.get(worker_id(ip)) for ip in fleet.retained]
        if not all(r and r.status == "ACTIVE" for r in retained) or not any(
            r and r.available for r in retained
        ):
            progress.reset_window()
            return "Waiting for all Coordinators to confirm the retained Workers"
    if progress.cancelling:
        return None
    progress.phase, message = await decommission_workers(
        peers,
        views,
        fleet.outgoing,
        fleet.retained,
        fleet.skipped,
        progress,
        now,
        settings.stable_period,
    )
    return message
