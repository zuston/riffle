"""Worker scale-down planning, restoration and cleanup without a Kubernetes server."""

import unittest
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, MagicMock, patch

from lightkube.models.meta_v1 import OwnerReference
from lightkube.resources.apps_v1 import StatefulSet
from lightkube.resources.core_v1 import Pod
from lightkube.types import PatchType
from pydantic import ValidationError

from controller import Observation, shrink, status_for, sync_scale_down
from decommission import Blocked, Peers, Registration, WorkerStatus, worker_id
from models import ClusterMetadata, ClusterSpec, DecommissionSettings
from resources import resources
from scale_down import ScaleDown, advance_scale_down, plan_scale_down, scale_fleet
from upgrade import Revision

LIVE = Revision(
    "example-worker-r3", "workers", 3, "v1", 4, False, "abc", "example-worker-config-r3"
)
META = ClusterMetadata(name="example", namespace="ns", generation=4, uid="cluster")


def pod(i: int) -> Pod:
    return Pod.from_dict(
        {
            "metadata": {
                "name": f"{LIVE.name}-{i}",
                "uid": f"pod-{i}",
                "ownerReferences": [
                    {
                        "name": LIVE.name,
                        "kind": "StatefulSet",
                        "apiVersion": "apps/v1",
                        "uid": LIVE.uid,
                        "controller": True,
                    }
                ],
            },
            "status": {"podIP": f"ip{i}", "conditions": [{"type": "Ready", "status": "True"}]},
        }
    )


def plan(count: int, previous: ScaleDown | None = None) -> ScaleDown:
    progress = plan_scale_down(LIVE, count, previous)
    assert progress
    return progress


class ScalePlanTests(unittest.TestCase):
    def test_policy_is_optional_and_not_part_of_the_worker_snapshot(self) -> None:
        settings = DecommissionSettings()
        self.assertEqual((settings.decommission_timeout, settings.stable_period), ("1d", "1min"))
        for invalid in ({"decommissionTimeout": "0s"}, {"force": True}):
            with self.assertRaises(ValidationError):
                DecommissionSettings.model_validate(invalid)
        spec = ClusterSpec.model_validate(
            {
                "worker": {
                    "image": "v1",
                    "replicas": 3,
                    "scaleDown": {"decommissionStablePeriod": "30s"},
                },
                "coordinator": {"image": "v1"},
            }
        )
        snapshot = next(resources(META, spec))
        self.assertEqual(snapshot.to_dict()["data"], {"worker": {"image": "v1"}})

    def test_retarget_tracks_lowest_ordinal_across_restarts(self) -> None:
        self.assertIsNone(plan_scale_down(None, 2, None))
        self.assertIsNone(plan_scale_down(LIVE, 5, None))
        self.assertIsNone(plan_scale_down(LIVE, 4, None))
        original = plan(3)
        original.stable_since = original.started_at
        lower = plan(2, original)
        self.assertIsNone(lower.stable_since)
        lower.phase = "Decommissioning"
        status = status_for(META, Observation("ScalingDown", "waiting", scale_down=lower), None)
        self.assertEqual(status["phase"], "ScalingDown")
        self.assertEqual(status["conditions"][0]["status"], "False")
        self.assertNotIn("upgrade", status)
        self.assertEqual(
            status["scaleDown"]["workersToRemove"], [f"{LIVE.name}-2", f"{LIVE.name}-3"]
        )
        restored = ScaleDown.model_validate(status["scaleDown"])
        higher = plan(3, restored)
        self.assertEqual(higher.lowest_ordinal, 2)
        self.assertEqual(higher.workers_to_remove, [f"{LIVE.name}-3"])
        self.assertEqual(
            scale_fleet(LIVE.name, [pod(i) for i in (3, 0, 2, 1)], higher).restoring, {"ip2"}
        )
        for n in (4, 6):
            self.assertTrue(plan(n, higher).cancelling)

    def test_skip_only_proven_never_started_pods(self) -> None:
        pods = [pod(i) for i in range(4)]
        progress = plan(2)
        for unsafe in (pods[:3], [*pods[:3], pod(4)], [*pods[:3], pod(2)]):
            with self.assertRaises(Blocked):
                scale_fleet(LIVE.name, unsafe, progress)
        pending = pods[3].to_dict()
        pending["status"] = {"phase": "Running"}
        with self.assertRaises(Blocked):
            scale_fleet(LIVE.name, [*pods[:3], Pod.from_dict(pending)], progress)
        pending["status"] = {"phase": "Pending"}
        fleet = scale_fleet(LIVE.name, [*pods[:3], Pod.from_dict(pending)], progress)
        self.assertEqual(fleet.skipped, ["pod-3"])
        self.assertEqual(set(fleet.outgoing), {"ip2"})

    def test_timeout_can_be_extended_or_cancelled(self) -> None:
        progress = plan(2)
        later = datetime.fromisoformat(progress.started_at) + timedelta(days=1)
        self.assertTrue(progress.expired(DecommissionSettings(), later))
        self.assertFalse(progress.expired(DecommissionSettings(decommissionTimeout="2d"), later))
        self.assertFalse(plan(4, progress).expired(DecommissionSettings(), later))

    def test_only_committed_cleanup_accepts_the_lower_live_count(self) -> None:
        progress = plan(2)
        smaller = replace(LIVE, replicas=2)
        for wrong in (None, smaller, replace(LIVE, uid="other"), replace(LIVE, terminating=True)):
            with self.assertRaises(Blocked):
                plan_scale_down(wrong, 2, progress)
        progress.phase = "Cleaning"
        with self.assertRaises(Blocked):
            plan_scale_down(LIVE, 4, progress)
        self.assertIs(plan_scale_down(smaller, 2, progress), progress)

    def test_interruption_keeps_the_operation_and_discards_quiet_time(self) -> None:
        progress = plan(2)
        progress.fingerprint = "previous"
        progress.stable_since = progress.last_sample = progress.started_at
        previous = status_for(
            META, Observation("ScalingDown", "decommissioning", scale_down=progress), None
        )
        for reason in ("Blocked", "RollingCoordinator"):
            status = status_for(META, Observation(reason, "waiting"), previous)
            restored = ScaleDown.model_validate(status["scaleDown"])
            self.assertIsNone(restored.fingerprint)
            self.assertIsNone(restored.stable_since)
            self.assertEqual(restored.worker_uid, LIVE.uid)


class ScaleDownTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.peers = AsyncMock(spec=Peers)
        self.peers.activate.return_value = True
        self.now = datetime.now(UTC)
        self.settings = DecommissionSettings(decommissionStablePeriod="10s")
        self.pods = [pod(i) for i in range(4)]
        self.views: dict[str, dict[str, Registration]] = {"first": {}, "second": {}}
        self.peers.registrations.side_effect = self.views.__getitem__
        self.outgoing = WorkerStatus(
            state="DECOMMISSIONED",
            safe_to_delete=True,
            active_applications=0,
            inflight_requests=0,
            received_bytes=1,
            read_bytes=2,
        )
        self.peers.status.return_value = self.outgoing
        for i in range(4):
            self.report(i, "ACTIVE" if i < 2 else "DECOMMISSIONED")

    def report(self, i: int, state: str) -> None:
        key = worker_id(f"ip{i}")
        for view in self.views.values():
            view[key] = Registration(
                id=key, status=state, available=state == "ACTIVE", last_heartbeat_age_ms=5
            )

    async def step(self, progress: ScaleDown, offset: int = 0, *, ready: bool = True) -> str | None:
        return await advance_scale_down(
            self.peers,
            list(self.views),
            scale_fleet(LIVE.name, self.pods, progress),
            self.settings,
            progress,
            self.now + timedelta(seconds=offset),
            quorum_ready=ready,
        )

    async def test_full_cancel_requires_local_state_and_both_heartbeats(self) -> None:
        progress = plan(4, plan(2))
        self.assertIsNotNone(await self.step(progress))
        self.report(2, "ACTIVE")
        self.report(3, "ACTIVE")
        self.peers.activate.return_value = False
        self.assertIsNotNone(await self.step(progress))
        self.peers.activate.return_value = True
        self.assertIsNone(await self.step(progress))
        self.peers.activate.assert_any_await("ip3", revert=True)
        self.peers.activate.assert_any_await("ip0", revert=False)
        self.peers.exclude.assert_not_awaited()
        self.peers.decommission.assert_not_awaited()

    async def test_only_new_or_restored_workers_need_activation(self) -> None:
        progress = plan(2)
        activated = {f"ip{i}": (f"pod-{i}", 0) for i in range(4)}
        await advance_scale_down(
            self.peers,
            list(self.views),
            scale_fleet(LIVE.name, self.pods, progress),
            self.settings,
            progress,
            self.now,
            quorum_ready=True,
            activated=activated,
        )
        self.peers.activate.assert_not_awaited()
        self.assertEqual(set(activated), {"ip0", "ip1"})
        progress = plan(3, progress)
        await advance_scale_down(
            self.peers,
            list(self.views),
            scale_fleet(LIVE.name, self.pods, progress),
            self.settings,
            progress,
            self.now,
            quorum_ready=True,
            activated=activated,
        )
        self.peers.activate.assert_awaited_once_with("ip2", revert=True)

    async def test_retarget_restores_only_the_returning_worker(self) -> None:
        progress = plan(3, plan(2))
        await self.step(progress)
        self.peers.status.assert_not_awaited()
        self.report(2, "ACTIVE")
        self.outgoing.state = "ACTIVE"
        await self.step(progress)
        self.peers.status.assert_awaited_once_with("ip3")
        self.peers.exclude.assert_awaited_once_with("ip3")
        self.peers.activate.assert_any_await("ip2", revert=True)

    async def test_no_removal_without_capacity_or_confirmation_from_both_peers(self) -> None:
        progress = plan(2)
        await self.step(progress, ready=False)
        for i in (0, 1):
            self.views["first"][worker_id(f"ip{i}")].available = False
        await self.step(progress)
        self.report(0, "ACTIVE")
        self.views["second"].pop(worker_id("ip3"))
        await self.step(progress)
        self.peers.status.assert_not_awaited()
        self.assertIsNone(progress.stable_since)

    async def test_recheck_apps_traffic_and_process_identity_before_cleanup(self) -> None:
        progress = plan(2)
        self.outgoing.active_applications = 1
        await self.step(progress)
        self.assertIsNone(progress.stable_since)
        self.outgoing.active_applications = 0
        await self.step(progress, 1)
        self.outgoing.received_bytes += 10
        await self.step(progress, 12)
        with patch("decommission.OBSERVER", "restarted"):
            await self.step(progress, 23)
            self.assertEqual(progress.phase, "Decommissioning")
            await self.step(progress, 34)
            self.assertEqual(progress.phase, "Cleaning")
            self.outgoing.safe_to_delete = False
            await self.step(progress, 35)
            self.assertEqual(progress.phase, "Decommissioning")
            self.assertIsNone(progress.stable_since)
        self.assertEqual(
            {c.args[0] for c in self.peers.status.await_args_list},
            {"ip2", "ip3"},
        )

    async def reconcile(self, progress: ScaleDown, offset: int) -> Observation:
        observed = Observation(
            "WorkersRegistered",
            "serving",
            endpoints=list(self.views),
            ready_coordinators=2,
            replicas=4,
            ready=4,
            desired_workers=progress.to_replicas,
        )
        with (
            patch("controller.coordinator_pod_hosts", return_value=list(self.views)),
            patch("controller.datetime") as clock,
        ):
            clock.now.return_value = self.now + timedelta(seconds=offset)
            return await sync_scale_down(
                AsyncMock(),
                META,
                LIVE,
                self.pods,
                self.peers,
                {},
                self.settings,
                progress,
                observed,
            )

    async def test_cleanup_intent_precedes_patch_and_late_traffic_aborts_it(self) -> None:
        progress = plan(2)
        with patch("controller.shrink") as shrink_set:
            await self.reconcile(progress, 0)
            observation = await self.reconcile(progress, 10)
            recorded = status_for(META, observation, None)
            self.assertEqual(recorded["scaleDown"]["phase"], "Cleaning")
            shrink_set.assert_not_awaited()
            progress = ScaleDown.model_validate(recorded["scaleDown"])
            self.outgoing.read_bytes += 1
            await self.reconcile(progress, 15)
            self.assertEqual(progress.phase, "Decommissioning")
            await self.reconcile(progress, 25)
            shrink_set.assert_not_awaited()
            await self.reconcile(progress, 30)
            shrink_set.assert_awaited_once()

    async def test_timeout_preserves_size_and_does_not_prevent_scale_out(self) -> None:
        progress = plan(2)
        progress.started_at = self.now.isoformat()
        paused = await self.reconcile(progress, 86400)
        self.assertEqual(progress.phase, "Paused")
        self.assertEqual(paused.replicas, 4)
        self.peers.exclude.assert_not_awaited()
        for i in (2, 3):
            self.report(i, "ACTIVE")
        resumed = await self.reconcile(plan(6, progress), 86401)
        self.assertEqual(resumed.reason, "WaitingForWorkers")
        self.assertIsNone(resumed.scale_down)
        self.peers.activate.assert_any_await("ip3", revert=True)

    async def test_shrink_rechecks_live_intent_and_pod_identities(self) -> None:
        spec = ClusterSpec.model_validate(
            {"worker": {"image": "v1", "replicas": 4}, "coordinator": {"image": "v1"}}
        )
        sts = list(resources(META, spec, revision=3))[-1]
        assert isinstance(sts, StatefulSet) and sts.metadata
        sts.metadata.resourceVersion = "23"
        sts.metadata.uid = LIVE.uid
        sts.metadata.ownerReferences = [
            OwnerReference(
                name=META.name,
                uid=META.uid,
                controller=True,
                apiVersion="riffle.io/v1alpha1",
                kind="RiffleCluster",
            )
        ]
        live = Revision.read(sts)
        progress = plan(2)
        await self.step(progress)
        await self.step(progress, 10)
        fleet = scale_fleet(live.name, self.pods, progress)
        parent = {
            "metadata": META.model_dump(),
            "spec": {"worker": {"replicas": 2}},
            "status": {"scaleDown": progress.model_dump(by_alias=True)},
        }
        client = MagicMock()
        client.get = AsyncMock()
        client.patch = AsyncMock()
        client.list.return_value.__aiter__.return_value = self.pods
        for bad in (
            {"status": {}},
            {"spec": {"worker": {"replicas": 3}}},
            {"metadata": {**META.model_dump(), "generation": 5}},
        ):
            client.get.side_effect = [sts, {**parent, **bad}]
            with self.assertRaises(Blocked):
                await shrink(client, META, live, progress, fleet)
        client.get.side_effect = [sts, parent]
        meta = self.pods[3].metadata
        assert meta
        meta.uid = "replacement"
        with self.assertRaises(Blocked):
            await shrink(client, META, live, progress, fleet)
        client.patch.assert_not_awaited()
        meta.uid = "pod-3"
        client.get.side_effect = [sts, parent]
        await shrink(client, META, live, progress, fleet)
        client.patch.assert_awaited_once_with(
            StatefulSet,
            LIVE.name,
            {"metadata": {"resourceVersion": "23"}, "spec": {"replicas": 2}},
            namespace="ns",
            patch_type=PatchType.MERGE,
        )
