"""Unit tests for Worker upgrades with in-memory peer observations."""

import tomllib
import unittest
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, call, patch

from lightkube.models.meta_v1 import OwnerReference
from lightkube.resources.apps_v1 import StatefulSet
from lightkube.resources.core_v1 import ConfigMap, Pod
from lightkube.types import CascadeType
from pydantic import ValidationError

from controller import retire
from decommission import (
    Blocked,
    Peers,
    Registration,
    WorkerStatus,
    never_started,
    seconds,
    worker_id,
)
from models import ClusterMetadata, ClusterSpec, UpgradeSettings, WorkerSpec
from resources import HTTP_PORT, REVISION, SPEC_HASH, resources, worker_config
from upgrade import (
    Progress,
    Revision,
    advance,
    plan_revision,
    select_revision,
)

OLD = Revision("demo-worker", "old", 1, "v1", 2, False, "hash1", "demo-worker-config-r1")
NEW = Revision("demo-worker-r2", "new", 2, "v2", 2, False, "hash2", "demo-worker-config-r2")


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
        with self.assertRaisesRegex(ValidationError, "metrics must be a nested object"):
            WorkerSpec.model_validate({"image": "a", "replicas": 1, "config": {"metrics": False}})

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
        self.assertEqual(select_revision([OLD], worker, NEW.spec_hash, 2), (2, OLD))
        self.assertEqual(select_revision([NEW, OLD], worker, NEW.spec_hash, 3), (2, OLD))
        self.assertEqual(select_revision([NEW], worker, NEW.spec_hash, 3), (2, None))
        worker.image = "v1"
        self.assertEqual(select_revision([OLD, NEW], worker, OLD.spec_hash, 3), (1, NEW))
        worker.replicas = 3
        with self.assertRaises(Blocked):
            select_revision([OLD, NEW], worker, OLD.spec_hash, 3)
        worker.image = "v3"
        with self.assertRaises(Blocked):
            select_revision([OLD, NEW], worker, OLD.spec_hash, 3)

    def test_config_only_change_and_rollback(self) -> None:
        worker = WorkerSpec(image="v1", replicas=2)
        changed = replace(NEW, image="v1")
        self.assertEqual(select_revision([OLD], worker, "hash2", 2), (2, OLD))
        self.assertEqual(select_revision([OLD, changed], worker, "hash1", 3), (1, changed))
        self.assertEqual(select_revision([OLD, changed], worker, "hash2", 3), (2, OLD))
        self.assertEqual(select_revision([OLD], worker, "hash2", 3), (3, OLD))
        with self.assertRaisesRegex(Blocked, "Finish or revert"):
            select_revision([OLD, changed], worker, "hash3", 3)
        with self.assertRaisesRegex(Blocked, "terminating"):
            select_revision([replace(OLD, terminating=True), changed], worker, "hash1", 3)

    def test_effective_worker_settings_define_revision(self) -> None:
        meta = ClusterMetadata(name="demo", uid="cluster", namespace="ns", generation=1)

        def digest(**overrides: object) -> str:
            spec = ClusterSpec.model_validate(
                {
                    "worker": {"image": "v1", "replicas": 2, **overrides},
                    "coordinator": {"image": "c"},
                }
            )
            manifest = list(resources(meta, spec))[-1]
            assert manifest.metadata and manifest.metadata.annotations
            return manifest.metadata.annotations[SPEC_HASH]

        base = digest()
        self.assertEqual(
            base, digest(replicas=5, revisionHistoryLimit=1, upgrade={"rollbackWindow": "1h"})
        )
        self.assertEqual(base, digest(config={"runtime_config": {"read_thread_num": 2}}))
        self.assertEqual(base, digest(config={"metrics": {}}))
        self.assertEqual(digest(config={"b": 2, "a": 1}), digest(config={"a": 1, "b": 2}))
        self.assertEqual(
            digest(resources={"limits": {"cpu": "1000m"}}), digest(resources={"limits": {"cpu": 1}})
        )
        for override in (
            {"image": "v2"},
            {"config": {"runtime_config": {"read_thread_num": 4}}},
            {"config": {"metrics": {"push_gateway_endpoint": "http://pushgateway:9091"}}},
            {"resources": {"requests": {"cpu": "500m"}}},
            {"memoryCapacityRatio": 0.5},
            {"memoryCapacity": "64M"},
            {"storage": "MEMORY"},
            {"disks": [{"type": "hostPath", "path": "/data1"}]},
            {"disks": [{"type": "ephemeral", "storageClassName": "fast", "size": "1Gi"}]},
            {"nodeSelector": {"role": "worker"}},
            {"podAntiAffinity": "required"},
            {"tolerations": [{"operator": "Exists"}]},
            {"topologySpreadConstraints": [{"topologyKey": "zone"}]},
        ):
            with self.subTest(override=override):
                self.assertNotEqual(base, digest(**override))

    def test_worker_configs_are_isolated_and_snapshot_omits_scale_and_policy(self) -> None:
        meta = ClusterMetadata(name="demo", uid="cluster", namespace="ns", generation=1)
        spec = ClusterSpec.model_validate(
            {
                "worker": {"image": "v1", "replicas": 2, "upgrade": {"startupTimeout": "2min"}},
                "coordinator": {"image": "c"},
            }
        )
        for number in (1, 2):
            spec.worker.config = {"tags": [f"version-{number}"]}
            snapshot, cm, coordinator, *_, sts = resources(meta, spec, number)
            assert isinstance(cm, ConfigMap) and cm.data and cm.metadata
            assert isinstance(coordinator, ConfigMap) and coordinator.data
            self.assertEqual(
                snapshot.to_dict()["data"],
                {"worker": {"image": "v1", "config": spec.worker.config}},
            )
            self.assertTrue(cm.immutable)
            self.assertEqual(cm.metadata.name, f"demo-worker-config-r{number}")
            self.assertEqual(
                tomllib.loads(cm.data["worker.toml"])["tags"], spec.worker.config["tags"]
            )
            self.assertNotIn("worker.toml", coordinator.data)
            volume = sts.to_dict()["spec"]["template"]["spec"]["volumes"][0]
            self.assertEqual(volume["configMap"]["name"], cm.metadata.name)

    def test_restart_reuses_reservation_but_rollback_consumes_number(self) -> None:
        worker = WorkerSpec(image="v1", replicas=2)
        candidate = replace(NEW, image=worker.image)
        plan = plan_revision([OLD], worker, "hash2", {}, None, None)
        assert plan.reservation
        self.assertEqual(plan.number, 2)
        restored = Progress.model_validate(plan.reservation.model_dump(by_alias=True))
        retry = plan_revision([OLD], worker, "hash2", {2: "hash2"}, plan.versions, restored)
        self.assertEqual(retry.number, 2)
        self.assertIsNone(retry.reservation)
        progress = Progress.resume(OLD, candidate, restored)
        self.assertEqual(progress.started_at, restored.started_at)
        self.assertEqual(progress.to_uid, candidate.uid)
        with self.assertRaisesRegex(Blocked, "replaced"):
            plan_revision(
                [OLD, replace(candidate, uid="other")], worker, "hash1", {}, plan.versions, progress
            )
        reverse = plan_revision([OLD, candidate], worker, "hash1", {}, plan.versions, progress)
        self.assertEqual(reverse.source, candidate)
        after = plan_revision([OLD], worker, "hash2", {}, reverse.versions, None)
        self.assertEqual(after.number, 3)
        self.assertEqual(plan_revision([], worker, "hash1", {1: "hash1"}, None, None).number, 1)

    def test_only_pending_workers_without_container_history_are_skippable(self) -> None:
        waiting = {
            "name": "worker",
            "ready": False,
            "restartCount": 0,
            "image": "test",
            "imageID": "",
            "state": {"waiting": {"reason": "ImagePullBackOff"}},
        }

        def pending(uid: str, **status: object) -> Pod:
            return Pod.from_dict(
                {
                    "metadata": {"uid": uid},
                    "status": {"phase": "Pending", **status},
                }
            )

        pods = [
            pending("unscheduled"),
            pending("pulling", podIP="a", containerStatuses=[waiting]),
            pending("unknown", podIP="b"),
            pending("restarting", podIP="c", containerStatuses=[{**waiting, "restartCount": 1}]),
            pending("running", phase="Running"),
        ]
        self.assertEqual(never_started(pods), ["pulling", "unscheduled"])


class WorkerAdminTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.peers = Peers(AsyncMock(), WorkerSpec(image="v1", replicas=1))
        self.admin = f"http://worker:{HTTP_PORT}/admin"

    async def test_activation_uses_plain_state(self) -> None:
        with patch.object(self.peers, "get", side_effect=["UNHEALTHY", "OK"]) as get:
            await self.peers.activate("worker")
            self.assertEqual(
                get.await_args_list,
                [call(f"{self.admin}?get_state"), call(f"{self.admin}?update_state=ACTIVE")],
            )

    async def test_invalid_state_blocks_activation(self) -> None:
        with patch.object(self.peers, "get", return_value="Uninitialized"):
            with self.assertRaises(ValidationError):
                await self.peers.activate("worker")

    async def test_rollback_cancels_both_decommissioning_and_idle_workers(self) -> None:
        for state in ("DECOMMISSIONING", "DECOMMISSIONED"):
            with (
                patch.object(self.peers, "get", return_value=state),
                patch.object(self.peers, "decommission") as rpc,
            ):
                await self.peers.activate("worker")
                rpc.assert_not_awaited()
                self.assertFalse(await self.peers.activate("worker", revert=True))
                rpc.assert_awaited_once_with("worker", cancel=True)

    async def test_decommission_requires_detailed_state(self) -> None:
        detail = WorkerStatus(
            state="DECOMMISSIONED",
            active_applications=0,
            inflight_requests=0,
            received_bytes=10,
            read_bytes=5,
            safe_to_delete=True,
        )
        with patch.object(self.peers, "get", return_value=detail.model_dump_json()) as get:
            self.assertEqual(await self.peers.status("worker"), detail)
            get.assert_awaited_once_with(f"{self.admin}?get_state=detail")
            get.return_value = "DECOMMISSIONED"
            with self.assertRaises(ValidationError):
                await self.peers.status("worker")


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
        self.assertTrue(self.progress.activation_started)
        self.peers.activate.assert_not_awaited()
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

    async def test_same_image_reversal_waits_for_new_apps_and_resets_old_window(self) -> None:
        candidate = replace(NEW, image=OLD.image)
        forward = Progress.resume(OLD, candidate, None)
        forward.activation_started = True
        forward.phase = "Decommissioning"
        forward.decommission_started_at = (self.now - timedelta(days=2)).isoformat()
        forward.stable_since = forward.decommission_started_at
        self.progress = Progress.resume(candidate, OLD, forward)
        self.assertEqual(self.progress.direction, "Rollback")
        self.assertIsNone(self.progress.stable_since)
        self.assertIsNone(self.progress.decommission_started_at)
        # Even if the Coordinator still says ACTIVE, the reactivation RPC must complete.
        self.peers.activate.return_value = False
        await self.step()
        self.peers.activate.assert_any_await("c", revert=True)
        self.peers.status.assert_not_awaited()
        self.peers.activate.return_value = True
        self.statuses["a"].state = "DECOMMISSIONING"
        self.statuses["a"].active_applications = 1
        self.report("a", "DECOMMISSIONING")
        await self.step(1)
        self.assertEqual(self.progress.remaining_app_registrations, 1)
        self.progress = Progress.resume(
            candidate,
            OLD,
            Progress.model_validate_json(self.progress.model_dump_json(by_alias=True)),
        )
        await self.step(20)
        self.assertEqual(self.progress.phase, "Decommissioning")
        self.statuses["a"].state = "DECOMMISSIONED"
        self.statuses["a"].active_applications = 0
        self.report("a", "DECOMMISSIONED")
        await self.step(21)
        await self.step(31)
        self.assertEqual(self.progress.phase, "Cleaning")

    async def test_pending_workers_never_skip_decommission_after_activation(self) -> None:
        forward = Progress.resume(OLD, NEW, None)
        for activated in (False, True):
            forward.activation_started = activated
            rollback = Progress.resume(NEW, OLD, forward)
            self.peers.activate.return_value = True
            for offset in (0, 15):
                await advance(
                    self.peers,
                    self.hosts,
                    {},
                    self.new,
                    2,
                    self.settings,
                    rollback,
                    self.now + timedelta(seconds=offset),
                    quorum_ready=True,
                    pending_uids=["pod1", "pod2"],
                )
            self.assertEqual(rollback.phase == "Cleaning", not activated)

    async def test_restart_requires_fresh_quiet_time_before_rollback_window(self) -> None:
        self.settings.rollback_window = "20s"
        await self.step()
        with patch("decommission.OBSERVER", "another-process"):
            await self.step(10)
            self.assertEqual(self.progress.phase, "Decommissioning")
            await self.step(20)
            self.assertEqual(self.progress.phase, "Retaining")
            await self.step(39)
            self.assertEqual(self.progress.phase, "Retaining")
            await self.step(40)
            self.assertEqual(self.progress.phase, "Cleaning")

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
            manifest.metadata.annotations = {"riffle.io/spec-hash": rev.spec_hash}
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
