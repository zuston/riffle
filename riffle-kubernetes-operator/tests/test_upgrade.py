"""Unit tests for Worker upgrades with in-memory peer observations."""

import tomllib
import unittest
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock

from lightkube.models.meta_v1 import OwnerReference
from lightkube.resources.apps_v1 import StatefulSet
from lightkube.types import CascadeType
from pydantic import ValidationError

from controller import retire
from models import ClusterMetadata, ClusterSpec, UpgradeSettings, WorkerSpec
from resources import REVISION, resources, worker_config
from upgrade import (
    Blocked,
    Peers,
    Progress,
    Registration,
    Revision,
    WorkerStatus,
    advance,
    seconds,
    select_revision,
    worker_id,
)

OLD = Revision("demo-worker", "old", 1, "v1", 2, False)
NEW = Revision("demo-worker-r2", "new", 2, "v2", 2, False)


class WorkerSpecTests(unittest.TestCase):
    def test_durations_and_protected_options(self) -> None:
        for duration, value in (
            ("1d", 86400),
            ("2min", 120),
            ("10s", 10),
            ("1h", 3600),
            ("50ms", 0.05),
        ):
            self.assertEqual(seconds(duration), value)
        for invalid in ("-1s", "1", "0s", 10, "2m", "1.2h"):
            with self.assertRaises(ValidationError):
                UpgradeSettings.model_validate({"startupTimeout": invalid})
        for key in ("initial_unhealthy_status_enable", "decommission_auto_shutdown_enable"):
            with self.assertRaises(ValidationError):
                WorkerSpec.model_validate({"image": "a", "replicas": 1, "config": {key: True}})

    def test_separate_pod_selectors_and_managed_lifecycle(self) -> None:
        meta = ClusterMetadata(name="demo", uid="cluster", namespace="ns", generation=1)
        spec = ClusterSpec.model_validate(
            {"worker": {"replicas": 2, "image": "v1"}, "coordinator": {"image": "c"}}
        )
        config = tomllib.loads(worker_config(meta, spec))
        self.assertTrue(config["initial_unhealthy_status_enable"])
        self.assertFalse(config["decommission_auto_shutdown_enable"])
        for rev in (OLD, NEW):
            spec.worker.image = rev.image
            sts = list(resources(meta, spec, rev.number))[-1]
            assert isinstance(sts, StatefulSet) and sts.metadata and sts.spec.template.metadata
            self.assertEqual(sts.metadata.name, rev.name)
            self.assertEqual(sts.spec.podManagementPolicy, "Parallel")
            self.assertEqual(sts.spec.template.metadata.labels, sts.spec.selector.matchLabels)
            self.assertEqual((sts.metadata.labels or {})[REVISION], str(rev.number))
            self.assertEqual((sts.spec.selector.matchLabels or {})[REVISION], str(rev.number))

    def test_revision_selection_recovers_and_reverses(self) -> None:
        worker = WorkerSpec(image="v2", replicas=2)
        self.assertEqual(select_revision([OLD], worker), (2, OLD))
        self.assertEqual(select_revision([NEW, OLD], worker), (2, OLD))
        self.assertEqual(select_revision([NEW], worker), (2, None))
        worker.image = "v1"
        self.assertEqual(select_revision([OLD, NEW], worker), (1, NEW))
        worker.replicas = 3
        with self.assertRaises(Blocked):
            select_revision([OLD, NEW], worker)
        worker.image = "v3"
        with self.assertRaises(Blocked):
            select_revision([OLD, NEW], worker)


class BlueGreenTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.old = {"a": ("a", 0), "b": ("b", 0)}
        self.new = {"c": ("c", 0), "d": ("d", 0)}
        self.progress = Progress.resume(OLD, NEW, None)
        self.now = datetime.now(UTC)
        self.settings = UpgradeSettings.model_validate({"decommissionStablePeriod": "10s"})
        self.peers = AsyncMock(spec=Peers)
        self.hosts = ["first", "second"]
        self.views: dict[str, dict[str, Registration]] = {host: {} for host in self.hosts}
        self.statuses = {
            ip: WorkerStatus(
                state="DECOMMISSIONED",
                active_applications=0,
                inflight_requests=0,
                received_bytes=10,
                read_bytes=5,
                safe_to_delete=True,
            )
            for ip in self.old
        }
        self.peers.status.side_effect = self.statuses.__getitem__
        self.peers.registrations.side_effect = self.views.__getitem__
        for ip in self.old | self.new:
            self.report(ip, "ACTIVE" if ip in self.new else "DECOMMISSIONED")

    def report(self, ip: str, state: str) -> None:
        for view in self.views.values():
            view[worker_id(ip)] = Registration(
                id=worker_id(ip),
                status=state,
                available=state == "ACTIVE",
                last_heartbeat_age_ms=50,
            )

    async def step(self, offset: int = 0, *, quorum_ready: bool = True) -> str:
        return await advance(
            self.peers,
            self.hosts,
            self.old,
            self.new,
            2,
            self.settings,
            self.progress,
            self.now + timedelta(seconds=offset),
            quorum_ready=quorum_ready,
        )

    async def test_switch_waits_for_all_new_workers_and_both_coordinators(self) -> None:
        for ip in self.old:
            self.statuses[ip].state = "ACTIVE"
            self.report(ip, "ACTIVE")
        self.new.pop("d")
        await self.step()
        self.new["d"] = ("d", 0)
        self.views["second"].pop(worker_id("d"))
        await self.step()
        self.peers.activate.assert_not_awaited()
        self.report("d", "UNHEALTHY")
        await self.step()
        self.peers.activate.assert_any_await("d", revert=False)
        self.peers.exclude.assert_not_awaited()
        self.report("d", "ACTIVE")
        await self.step(quorum_ready=False)
        self.peers.exclude.assert_not_awaited()
        await self.step()
        self.assertEqual(self.peers.exclude.await_count, 2)
        for ip in self.old:
            self.statuses[ip].state = "UNHEALTHY"
        await self.step()
        self.peers.decommission.assert_not_awaited()
        for ip in self.old:
            self.report(ip, "UNHEALTHY")
        await self.step()
        self.assertEqual(self.peers.decommission.await_count, 2)
        self.assertEqual(self.progress.phase, "Decommissioning")

    async def test_no_cleanup_with_apps_requests_or_ambiguous_observations(self) -> None:
        a = self.statuses["a"]
        a.active_applications = 1
        await self.step()
        await self.step(15)
        self.assertEqual(self.progress.remaining_app_registrations, 1)
        self.assertIsNone(self.progress.stable_since)
        a.active_applications = 0
        a.inflight_requests = 1
        await self.step(20)
        self.assertIsNone(self.progress.stable_since)
        a.inflight_requests = 0
        a.safe_to_delete = False
        await self.step(25)
        self.assertIsNone(self.progress.stable_since)
        a.safe_to_delete = True
        await self.step(30)
        self.views["second"].pop(worker_id("a"))
        await self.step(42)
        self.assertIsNone(self.progress.stable_since)
        self.assertNotEqual(self.progress.phase, "Cleaning")

    async def test_traffic_restart_and_monitoring_gap_reset_stability(self) -> None:
        await self.step()
        self.statuses["a"].read_bytes += 1
        await self.step(10)
        self.old["a"] = ("a", 1)
        await self.step(20)
        await self.step(70)
        self.assertNotEqual(self.progress.phase, "Cleaning")
        persisted = self.progress.model_dump(by_alias=True)
        self.progress = Progress.resume(OLD, NEW, Progress.model_validate(persisted))
        await self.step(79)
        self.assertEqual(self.progress.phase, "Decommissioning")
        await self.step(80)
        self.assertEqual(self.progress.phase, "Cleaning")

    async def test_both_timeouts_retain_workers(self) -> None:
        self.settings.startup_timeout = "10s"
        await self.step(12)
        self.assertEqual(self.progress.phase, "Paused")
        self.peers.status.assert_not_awaited()
        self.settings.startup_timeout = "1h"
        self.settings.decommission_timeout = "5s"
        await self.step(13)
        await self.step(25)
        self.assertEqual(self.progress.phase, "Paused")
        self.assertIsNone(self.progress.stable_since)

    async def test_revert_reactivates_the_original_fleet(self) -> None:
        original = Progress.resume(NEW, OLD, None)
        self.progress = Progress.resume(OLD, NEW, original)
        self.report("d", "DECOMMISSIONING")
        await self.step()
        self.peers.activate.assert_any_await("d", revert=True)
        self.peers.exclude.assert_not_awaited()

    async def test_retire_checks_latest_parent_and_both_owners(self) -> None:
        client = AsyncMock()
        meta = ClusterMetadata(name="demo", uid="cluster", namespace="ns", generation=2)
        spec = ClusterSpec.model_validate(
            {"worker": {"image": "v1", "replicas": 2}, "coordinator": {"image": "c"}}
        )
        objects: list[StatefulSet] = []
        for rev in (OLD, NEW):
            spec.worker.image = rev.image
            manifest = list(resources(meta, spec, rev.number))[-1]
            assert isinstance(manifest, StatefulSet) and manifest.metadata
            manifest.metadata.uid = rev.uid
            manifest.metadata.ownerReferences = [
                OwnerReference(
                    apiVersion="riffle.io/v1alpha1",
                    kind="RiffleCluster",
                    name=meta.name,
                    uid=meta.uid,
                    controller=True,
                )
            ]
            objects.append(manifest)
        parent = {
            "metadata": meta.model_dump(),
            "status": {"upgrade": {"phase": "Cleaning", "fromUid": OLD.uid, "toUid": NEW.uid}},
        }
        client.get.side_effect = [
            *objects,
            {**parent, "metadata": {**meta.model_dump(), "generation": 3}},
        ]
        with self.assertRaises(Blocked):
            await retire(client, meta, OLD, NEW)
        client.get.side_effect = [*objects, {**parent, "status": {}}]
        with self.assertRaises(Blocked):
            await retire(client, meta, OLD, NEW)
        client.delete.assert_not_awaited()
        client.get.side_effect = [*objects, parent]
        await retire(client, meta, OLD, NEW)
        client.delete.assert_awaited_once_with(
            StatefulSet, OLD.name, namespace="ns", cascade=CascadeType.FOREGROUND
        )
        assert objects[1].metadata
        objects[1].metadata.uid = "different"
        client.get.side_effect = objects
        with self.assertRaises(Blocked):
            await retire(client, meta, OLD, NEW)
        self.assertEqual(client.delete.await_count, 1)
