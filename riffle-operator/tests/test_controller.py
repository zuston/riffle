import logging
import os
import tomllib
import unittest
from unittest.mock import AsyncMock, patch

import yaml
from lightkube.models.meta_v1 import ObjectMeta
from lightkube.resources.apps_v1 import StatefulSet
from lightkube.resources.core_v1 import ConfigMap, Pod

from controller import (
    Blocked,
    Observation,
    ensure,
    owned_workers,
    reconcile_spec,
    status_for,
    sync_cluster,
)
from models import ClusterMetadata, ClusterSpec, EphemeralDisk, HostPathDisk
from resources import resources, worker_config


def cluster(example: str = "example") -> tuple[ClusterMetadata, ClusterSpec]:
    with open(f"deploy/{example}.yaml") as stream:
        cr = yaml.safe_load(stream)
    cr["metadata"].update(namespace="test", uid="test-uid", generation=1)
    return ClusterMetadata.model_validate(cr["metadata"]), ClusterSpec.model_validate(cr["spec"])


def owner(uid: str) -> dict[str, str | bool]:
    return {
        "apiVersion": "riffle.io/v1alpha1",
        "kind": "RiffleCluster",
        "controller": True,
        "name": "demo",
        "uid": uid,
    }


class RenderTests(unittest.TestCase):
    def test_local_disk_and_worker_identity(self) -> None:
        meta, spec = cluster()
        rendered = [obj.to_dict() for obj in resources(meta, spec)]
        config = tomllib.loads(rendered[0]["data"]["worker.toml"])
        self.assertEqual(config["coordinator_quorum"], ["demo-coordinator:21000"])
        self.assertFalse(config["fallback_random_ports_enable"])
        stateful_set = rendered[-1]["spec"]
        self.assertEqual(stateful_set["updateStrategy"]["type"], "OnDelete")
        pod = stateful_set["template"]["spec"]
        wait = pod["initContainers"][0]
        self.assertIn("/dev/tcp/demo-coordinator/21000", wait["command"][-1])
        container = pod["containers"][0]
        paths = [v["mountPath"] for v in container["volumeMounts"] if v["name"] == "data"]
        self.assertEqual(paths, ["/data/riffle"])
        self.assertIn({"name": "data", "emptyDir": {}}, pod["volumes"])
        self.assertEqual(config["localfile_store"]["data_paths"], paths)
        env = next(item for item in container["env"] if item["name"] == "WORKER_IP")
        self.assertEqual(env["valueFrom"]["fieldRef"]["fieldPath"], "status.podIP")
        for manifest in rendered:
            self.assertEqual(manifest["metadata"]["namespace"], "test")

    def test_memory_only(self) -> None:
        meta, spec = cluster()
        spec.worker.storage = "MEMORY"
        self.assertNotIn("localfile_store", tomllib.loads(worker_config("demo", spec.worker)))
        pod = list(resources(meta, spec))[-1].to_dict()["spec"]["template"]["spec"]
        self.assertEqual([v["name"] for v in pod["volumes"]], ["config"])

    def test_ephemeral_volumes_are_per_pod_claims(self) -> None:
        meta, spec = cluster("ephemeral")
        disks = spec.worker.disks
        assert disks is not None
        disks.append(
            EphemeralDisk(type="ephemeral", storageClassName="hyperdisk-balanced", size="1Ti")
        )
        rendered = [obj.to_dict() for obj in resources(meta, spec)]
        self.assertEqual(
            [manifest["kind"] for manifest in rendered],
            ["ConfigMap", "Service", "Service", "Deployment", "StatefulSet"],
        )
        coordinator = rendered[-2]["spec"]["template"]["spec"]
        self.assertEqual([v["name"] for v in coordinator["volumes"]], ["config"])
        sts = StatefulSet.from_dict(rendered[-1]).to_dict()["spec"]
        self.assertNotIn("volumeClaimTemplates", sts)
        pod = sts["template"]["spec"]
        self.assertEqual([c["name"] for c in pod["initContainers"]], ["wait-for-coordinator"])
        paths = tomllib.loads(rendered[0]["data"]["worker.toml"])["localfile_store"]["data_paths"]
        self.assertEqual(paths, ["/data/riffle-0", "/data/riffle-1"])
        for i, disk in enumerate(disks):
            assert isinstance(disk, EphemeralDisk)
            name = f"data-{i}"
            volume = next(v for v in pod["volumes"] if v["name"] == name)
            self.assertEqual(
                volume["ephemeral"]["volumeClaimTemplate"]["spec"],
                {
                    "accessModes": ["ReadWriteOnce"],
                    "storageClassName": disk.storage_class_name,
                    "resources": {"requests": {"storage": disk.size}},
                },
            )
            self.assertIn(
                {"name": name, "mountPath": paths[i]}, pod["containers"][0]["volumeMounts"]
            )

    def test_mixed_disks_only_prepare_hostpaths(self) -> None:
        meta, spec = cluster("ephemeral")
        assert spec.worker.disks is not None
        spec.worker.disks.append(HostPathDisk(type="hostPath", path="/data1/riffle"))
        pod = list(resources(meta, spec))[-1].to_dict()["spec"]["template"]["spec"]
        init = next(c for c in pod["initContainers"] if c["name"] == "prepare-disks")
        self.assertEqual(init["volumeMounts"], [{"name": "data-1", "mountPath": "/data/riffle-1"}])
        self.assertNotIn("/data/riffle-0", init["command"])
        self.assertIn("/data/riffle-1", init["command"])
        mounts = pod["containers"][0]["volumeMounts"]
        self.assertNotIn("subPathExpr", next(v for v in mounts if v["name"] == "data-0"))
        self.assertIn("subPathExpr", next(v for v in mounts if v["name"] == "data-1"))

    def test_hostpaths_are_worker_only_and_match_toml_in_order(self) -> None:
        meta, spec = cluster("hostpath")
        rendered = [obj.to_dict() for obj in resources(meta, spec)]
        config = tomllib.loads(rendered[0]["data"]["worker.toml"])
        coordinator = rendered[-2]["spec"]["template"]["spec"]
        self.assertEqual([v["name"] for v in coordinator["volumes"]], ["config"])
        pod = rendered[-1]["spec"]["template"]["spec"]
        self.assertTrue(pod["securityContext"]["runAsNonRoot"])
        volumes = {v["name"]: v for v in pod["volumes"]}
        worker = pod["containers"][0]
        mounts = [m for m in worker["volumeMounts"] if m["name"] != "config"]
        paths = [m["mountPath"] for m in mounts]
        self.assertEqual(len(set(paths)), 2)
        self.assertEqual(config["localfile_store"]["data_paths"], paths)
        self.assertEqual(
            [volumes[m["name"]]["hostPath"] for m in mounts],
            [
                {"path": "/data1/riffle", "type": "Directory"},
                {"path": "/data2/riffle", "type": "Directory"},
            ],
        )
        init = next(c for c in pod["initContainers"] if c["name"] == "prepare-disks")
        self.assertEqual([m["mountPath"] for m in init["volumeMounts"]], paths)
        for container in (init, worker):
            fields = {
                v["name"]: v["valueFrom"]["fieldRef"]["fieldPath"]
                for v in container["env"]
                if "valueFrom" in v
            }
            self.assertEqual(fields["POD_UID"], "metadata.uid")
            self.assertEqual(fields["POD_NAME"], "metadata.name")
        for mount in mounts:
            self.assertEqual(mount["subPathExpr"], "$(POD_NAME)-$(POD_UID)")
        for manifest in rendered:
            self.assertEqual(manifest["metadata"]["namespace"], "test")

    def test_counts_only_current_owned_pods_and_matching_registrations(self) -> None:
        def pod(uid: str, ip: str, deleted: bool = False) -> Pod:
            metadata: dict[str, object] = {"ownerReferences": [owner(uid)], "name": ip, "uid": ip}
            if deleted:
                metadata["deletionTimestamp"] = "2026-01-01T00:00:00Z"
            return Pod.from_dict(
                {
                    "metadata": metadata,
                    "status": {
                        "podIP": ip,
                        "conditions": [{"type": "Ready", "status": "True"}],
                    },
                }
            )

        pods = [
            pod("a", "10.0.0.1"),
            pod("a", "10.0.0.2"),
            pod("b", "10.0.0.3"),
            pod("a", "10.0.0.4", deleted=True),
        ]
        registered = {f"10.0.0.{i}-21100-22200" for i in [1, 3, 4, 5]}
        workers = owned_workers(pods, "a")
        self.assertEqual(sum(w.ready for w in workers.values()), 2)
        self.assertEqual(len(registered & {w.server_id for w in workers.values()}), 1)

    def test_ready_condition_is_stable(self) -> None:
        meta, _ = cluster()
        observation = Observation("WorkersRegistered", "ok", 2, 2)
        status = status_for(meta, observation, None)
        status["conditions"][0]["lastTransitionTime"] = "2026-01-01T00:00:00Z"
        self.assertEqual(status_for(meta, observation, status), status)


class GuardTests(unittest.IsolatedAsyncioTestCase):
    @patch.dict(os.environ, {"RIFFLE_HOST_PATHS": "/data1/riffle,/data2/riffle-backup"})
    async def test_hostpaths_require_exact_approval_before_any_writes(self) -> None:
        client = AsyncMock()
        with self.assertRaisesRegex(Blocked, "/data2/riffle "):
            await sync_cluster(client, *cluster("hostpath"))
        client.create.assert_not_awaited()
        client.apply.assert_not_awaited()

    async def test_foreign_configmap_is_untouched(self) -> None:
        meta, spec = cluster()
        manifest = list(resources(meta, spec))[0]
        client = AsyncMock()
        client.get.return_value = ConfigMap.from_dict(
            {"metadata": {"ownerReferences": [owner("other")]}}
        )
        with self.assertRaises(Blocked):
            await ensure(client, meta, manifest)
        client.apply.assert_not_awaited()

    async def test_drift_cannot_trigger_scale_down(self) -> None:
        meta, spec = cluster()
        manifest = list(resources(meta, spec))[-1]
        live = StatefulSet.from_dict(manifest.to_dict())
        live.spec.replicas = 3
        live.metadata = ObjectMeta.from_dict({"ownerReferences": [owner("test-uid")]})
        client = AsyncMock()
        client.get.return_value = live
        await ensure(client, meta, manifest)
        client.apply.assert_awaited_once()
        self.assertEqual(client.apply.await_args.args[0].spec.replicas, 3)

    async def test_invalid_spec_is_blocked_before_any_child_writes(self) -> None:
        meta, _ = cluster()
        client = AsyncMock()
        raw_spec = {"image": "test", "worker": {"replicas": "2"}}
        result = await reconcile_spec(client, meta, raw_spec, logging.getLogger("test"))
        client.create.assert_not_awaited()
        client.apply.assert_not_awaited()
        status = status_for(meta, result, None)
        self.assertEqual(status["phase"], "Blocked")
        self.assertIn("spec.worker.replicas", status["conditions"][0]["message"])
