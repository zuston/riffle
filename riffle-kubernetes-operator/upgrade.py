"""Blue-green Worker upgrades. Only retire a whole revision after a quiet period."""

import re
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Literal

from lightkube.resources.apps_v1 import StatefulSet

from decommission import (
    Blocked,
    DecommissionProgress,
    Fleet,
    Peers,
    batch,
    decommission_workers,
    seconds,
    worker_id,
)
from models import UpgradeSettings, WorkerSpec, WorkerVersions
from resources import REVISION, SPEC_HASH


@dataclass(frozen=True)
class Revision:
    name: str
    uid: str
    number: int
    image: str
    replicas: int
    terminating: bool
    spec_hash: str
    config_map: str

    @classmethod
    def read(cls, obj: StatefulSet) -> "Revision":
        meta = obj.metadata
        pod = obj.spec.template.spec
        if not meta or not meta.uid or not meta.name or not pod or not pod.containers:
            raise Blocked("Incomplete Worker StatefulSet")
        image = pod.containers[0].image
        label = (meta.labels or {}).get(REVISION, "")
        if not re.fullmatch("[1-9][0-9]*", label):
            raise Blocked(f"Unversioned Worker StatefulSet/{meta.name}")
        config_map = next(
            (v.configMap.name for v in pod.volumes or [] if v.name == "config" and v.configMap),
            None,
        )
        if not config_map or not image:
            raise Blocked(f"Missing configuration on Worker StatefulSet/{meta.name}")
        return cls(
            meta.name,
            meta.uid,
            int(label),
            image,
            obj.spec.replicas or 0,
            bool(meta.deletionTimestamp),
            (meta.annotations or {}).get(SPEC_HASH, ""),
            config_map,
        )


def select_revision(
    sets: list[Revision], worker: WorkerSpec, digest: str, next_number: int
) -> tuple[int, Revision | None]:
    """Derive the upgrade direction from live objects, including after a restart or revert."""
    if not sets:
        return next_number, None
    if len(sets) > 2 or len({s.number for s in sets}) != len(sets):
        raise Blocked("Expected at most two distinct Worker revisions")
    matches = [s for s in sets if s.image == worker.image and s.spec_hash == digest]
    if len(matches) > 1 or (len(sets) == 2 and not matches):
        raise Blocked("Finish or revert the current Worker upgrade before starting another")
    target = matches[0].number if matches else next_number
    if matches and matches[0].terminating:
        raise Blocked("Cannot revert to a terminating Worker revision")
    source = next((s for s in sets if s.number != target), None)
    if source and any(s.replicas != worker.replicas for s in sets):
        raise Blocked("Cannot change Worker count during a blue-green upgrade")
    return target, source


class Progress(DecommissionProgress):
    from_image: str
    to_image: str
    from_uid: str
    to_uid: str
    from_revision: int = 0
    to_revision: int = 0
    from_hash: str = ""
    to_hash: str = ""
    direction: Literal["Forward", "Rollback"] = "Forward"
    phase: Literal[
        "Preparing",
        "Provisioning",
        "Activating",
        "Switching",
        "Decommissioning",
        "Retaining",
        "Cleaning",
        "Paused",
    ] = "Provisioning"
    started_at: str
    reverting: bool = False
    # Older operators did not record this intent. Assume they may have sent traffic.
    activation_started: bool = True
    cancelling_provisioning: bool = False
    retained_since: str | None = None

    @classmethod
    def resume(cls, source: Revision, target: Revision, previous: "Progress | None") -> "Progress":
        if (
            previous
            and previous.phase == "Preparing"
            and previous.from_uid == source.uid
            and previous.to_hash == target.spec_hash
        ):
            return previous.model_copy(update={"to_uid": target.uid, "phase": "Provisioning"})
        if previous and previous.from_uid == source.uid and previous.to_uid == target.uid:
            if previous.from_hash and (
                previous.from_hash != source.spec_hash or previous.to_hash != target.spec_hash
            ):
                raise Blocked("Worker configuration changed in place during upgrade")
            return previous
        rollback = target.number < source.number
        return cls(
            from_image=source.image,
            to_image=target.image,
            from_uid=source.uid,
            to_uid=target.uid,
            from_revision=source.number,
            to_revision=target.number,
            from_hash=source.spec_hash,
            to_hash=target.spec_hash,
            direction="Rollback" if rollback else "Forward",
            started_at=datetime.now(UTC).isoformat(),
            reverting=rollback or bool(previous and previous.from_uid == target.uid),
            activation_started=rollback or previous is not None,
            cancelling_provisioning=bool(
                rollback
                and previous
                and not previous.activation_started
                and (
                    previous.to_uid == source.uid
                    or (
                        previous.phase == "Preparing"
                        and previous.to_revision == source.number
                        and previous.to_hash == source.spec_hash
                    )
                )
            ),
        )


@dataclass(frozen=True)
class WorkerPlan:
    number: int
    source: Revision | None
    existing: Revision | None
    versions: WorkerVersions
    reservation: Progress | None


def plan_revision(
    sets: list[Revision],
    worker: WorkerSpec,
    digest: str,
    history: dict[int, str | None],
    versions: WorkerVersions | None,
    previous: Progress | None,
) -> WorkerPlan:
    """Reserve numbers once and recover from live revisions after a restart."""
    high = max(
        [versions["lastAllocatedRevision"] if versions else 0, *history, *(s.number for s in sets)]
    )
    if previous and previous.to_uid:
        live = {s.uid for s in sets}
        if live != {previous.from_uid, previous.to_uid} and not (
            previous.phase == "Cleaning" and live == {previous.to_uid}
        ):
            raise Blocked("Worker revision missing or replaced during upgrade")
    if previous and previous.phase == "Preparing":
        if not any(s.uid == previous.from_uid for s in sets):
            raise Blocked("Worker source changed during preparation")
        if digest not in (previous.from_hash, previous.to_hash):
            raise Blocked("Finish or revert the current Worker upgrade before starting another")
    reserved = previous and previous.phase == "Preparing" and previous.to_hash == digest
    number = previous.to_revision if previous and reserved else high + 1
    if not sets and history.get(high) == digest:
        # Cold start can wait for the Coordinator across many reconciliations.
        number = high
    revision, source = select_revision(sets, worker, digest, number)
    existing = next((s for s in sets if s.number == revision), None)
    state: WorkerVersions = {
        "currentRevision": min(source.number, revision) if source else revision,
        "lastAllocatedRevision": max(high, revision),
    }
    plan = None
    if source:
        if previous and previous.phase == "Cleaning" and previous.from_uid != source.uid:
            raise Blocked("Cannot reverse Worker cleanup")
        state.update(targetRevision=revision, targetHash=digest)
        if not existing and not reserved:
            # Commit the reservation before creating children. A retry reuses this number.
            plan = Progress(
                from_image=source.image,
                to_image=worker.image,
                from_uid=source.uid,
                to_uid="",
                from_revision=source.number,
                to_revision=revision,
                from_hash=source.spec_hash,
                to_hash=digest,
                phase="Preparing",
                started_at=datetime.now(UTC).isoformat(),
                activation_started=False,
            )
    return WorkerPlan(revision, source, existing, state, plan)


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
    pending_uids: list[str] | None = None,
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
    if not progress.retained_since and (
        now - datetime.fromisoformat(started)
    ).total_seconds() >= seconds(timeout):
        progress.phase = "Paused"
        return wait(
            f"Timeout after {timeout}. Both revisions retained. Extend the timeout or restore the previous Worker spec."
        )

    progress.phase = "Decommissioning" if progress.decommission_started_at else "Provisioning"
    if len(new) != count or set(new) & set(old):
        return wait(f"Waiting for new Workers: {len(new)}/{count} ready")

    views = list((await batch(hosts, peers.registrations)).values())
    if not views or not all(worker_id(ip) in view for ip in new for view in views):
        return wait("Waiting for all Coordinators to register every new Worker")

    # The initial UNHEALTHY state prevents a partially provisioned fleet serving traffic.
    assignable = all(
        view[worker_id(ip)].status == "ACTIVE" and view[worker_id(ip)].available
        for ip in new
        for view in views
    )
    # On reversal an ACTIVE heartbeat can predate the last exclusion or decommission RPC.
    # Verify the Workers themselves before excluding the other fleet.
    if not assignable or (progress.reverting and not progress.decommission_started_at):
        progress.phase = "Activating"
        if not progress.activation_started:
            # Persist the intent before the first RPC, even if the operator dies mid-batch.
            progress.activation_started = True
            return wait("All Workers registered. Preparing to activate the new revision")
        active = await batch(list(new), lambda ip: peers.activate(ip, revert=progress.reverting))
        if not assignable or not all(active.values()):
            return wait("Waiting for every new Worker to be assignable on all Coordinators")

    progress.activation_started = True
    if not quorum_ready:
        return wait("Waiting for all Coordinator gRPC services to serve the new revision")
    # Aborting a rollout blocked on scheduling must not require nonexistent Worker RPCs.
    # Once activation was attempted, a missing Worker always blocks cleanup.
    skipped = pending_uids if progress.cancelling_provisioning and pending_uids else []
    if len(old) + len(skipped) != count:
        return wait("Cannot verify every old Worker, retaining the entire revision")
    progress.phase, message = await decommission_workers(
        peers, views, old, new, skipped, progress, now, settings.stable_period
    )
    if progress.phase != "Cleaning":
        return message
    if progress.direction == "Forward" and seconds(settings.rollback_window):
        if not progress.retained_since:
            progress.retained_since = now.isoformat()
        if (now - datetime.fromisoformat(progress.retained_since)).total_seconds() < seconds(
            settings.rollback_window
        ):
            progress.phase = "Retaining"
            return f"Keeping decommissioned Workers for rollback for {settings.rollback_window}"
    progress.phase = "Cleaning"
    return "All old Workers safely decommissioned"
