import logging
import os
import tomllib
import unittest
from unittest.mock import AsyncMock, MagicMock, patch

import grpc
import yaml
from lightkube import ApiError
from lightkube.models.apps_v1 import StatefulSetStatus
from lightkube.models.meta_v1 import ObjectMeta, Status
from lightkube.resources.apps_v1 import Deployment, StatefulSet
from lightkube.resources.core_v1 import ConfigMap, Pod

from controller import (
    Blocked,
    Observation,
    coordinator_rollout,
    ensure,
    observe_workers,
    partitioned,
    prune_coordinator_configs,
    reconcile_monitor,
    reconcile_spec,
    status_for,
    sync_cluster,
    worker_inventory,
)
from models import ClusterMetadata, ClusterSpec, EphemeralDisk, HostPathDisk, PodMonitorSpec
from resources import PodMonitor, config_name, pod_monitor, pod_template, resources, worker_config
from upgrade import Revision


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
    def test_worker_init_containers_use_the_worker_image(self) -> None:
        meta, spec = cluster("hostpath")
        spec.coordinator.image = "registry.example.com/coordinator:v1"
        spec.worker.image = "registry.example.com/server:v2"
        coordinator = pod_template(meta.name, spec, "coordinator").to_dict()["spec"]
        worker = pod_template(meta.name, spec, "worker").to_dict()["spec"]
        self.assertEqual(coordinator["containers"][0]["image"], spec.coordinator.image)
        self.assertEqual(worker["containers"][0]["image"], spec.worker.image)
        self.assertEqual(
            {c["name"]: c["image"] for c in worker["initContainers"]},
            {"wait-for-coordinator": spec.worker.image, "prepare-disks": spec.worker.image},
        )

    def test_local_disk_and_worker_identity(self) -> None:
        meta, spec = cluster()
        rendered = [obj.to_dict() for obj in resources(meta, spec)]
        config = tomllib.loads(rendered[1]["data"]["worker.toml"])
        self.assertEqual(
            config["coordinator_quorum"],
            [
                "demo-coordinator-0.demo-coordinator:21000",
                "demo-coordinator-1.demo-coordinator:21000",
            ],
        )
        self.assertFalse(config["fallback_random_ports_enable"])
        stateful_set = rendered[-1]["spec"]
        self.assertEqual(stateful_set["updateStrategy"]["type"], "OnDelete")
        pod = stateful_set["template"]["spec"]
        wait = pod["initContainers"][0]
        self.assertEqual(
            wait["command"][-3:],
            ["21000", "demo-coordinator-0.demo-coordinator", "demo-coordinator-1.demo-coordinator"],
        )
        container = pod["containers"][0]
        paths = [v["mountPath"] for v in container["volumeMounts"] if v["name"] == "data"]
        self.assertEqual(paths, ["/data/riffle"])
        self.assertIn({"name": "data", "emptyDir": {}}, pod["volumes"])
        self.assertEqual(config["localfile_store"]["data_paths"], paths)
        env = next(item for item in container["env"] if item["name"] == "WORKER_IP")
        self.assertEqual(env["valueFrom"]["fieldRef"]["fieldPath"], "status.podIP")
        for manifest in rendered:
            self.assertEqual(manifest["metadata"]["namespace"], "test")

    def test_coordinator_services_map_to_distinct_ordinals(self) -> None:
        meta, spec = cluster()
        for count in (1, 2):
            spec.coordinator.replicas = count
            rendered = [r.to_dict() for r in resources(meta, spec)]
            manifests = {
                obj["metadata"]["name"]: obj for obj in rendered if obj["kind"] == "Service"
            }
            self.assertEqual(len(manifests), count + 2)
            self.assertEqual(manifests["demo-coordinator"]["spec"]["clusterIP"], "None")
            sts = rendered[-2]["spec"]
            self.assertEqual(sts["serviceName"], "demo-coordinator")
            self.assertEqual(sts["replicas"], count)
            self.assertEqual(sts["podManagementPolicy"], "Parallel")
            self.assertEqual(
                sts["updateStrategy"], {"type": "RollingUpdate", "rollingUpdate": {"partition": 0}}
            )
            container = sts["template"]["spec"]["containers"][0]
            self.assertEqual(container["lifecycle"]["preStop"]["sleep"]["seconds"], 8)
            hosts = [f"demo-coordinator-{i}" for i in range(count)]
            for host in hosts:
                service = manifests[host]["spec"]
                self.assertNotIn("clusterIP", service)
                self.assertEqual(
                    service["selector"],
                    {
                        **sts["selector"]["matchLabels"],
                        "statefulset.kubernetes.io/pod-name": host,
                    },
                )
            self.assertEqual(
                tomllib.loads(worker_config(meta, spec))["coordinator_quorum"],
                [f"{host}.demo-coordinator:21000" for host in hosts],
            )

    def test_coordinator_changes_are_isolated_from_worker_revisions(self) -> None:
        meta, spec = cluster()
        spec.coordinator.config = {"max_assignment_servers": 2, "assignment_strategy": "basic"}
        original = [r.to_dict() for r in resources(meta, spec)]
        spec.coordinator.config = dict(reversed(list(spec.coordinator.config.items())))
        reordered = [r.to_dict() for r in resources(meta, spec)]
        self.assertEqual(reordered[2]["metadata"], original[2]["metadata"])
        self.assertEqual(reordered[-2], original[-2])
        spec.coordinator.config["max_assignment_servers"] = 1
        updated = [r.to_dict() for r in resources(meta, spec)]
        for index in (0, 1, -1):
            self.assertEqual(original[index], updated[index])
        cm = updated[2]
        self.assertTrue(cm["immutable"])
        self.assertNotEqual(cm["metadata"]["name"], original[2]["metadata"]["name"])
        pod = updated[-2]["spec"]["template"]["spec"]
        self.assertEqual(pod["volumes"][0]["configMap"]["name"], cm["metadata"]["name"])
        self.assertEqual(updated[-2]["metadata"], original[-2]["metadata"])
        legacy = list(resources(meta, spec, legacy_coordinator=True))
        self.assertFalse(any(r.metadata and r.metadata.name == "demo-config" for r in legacy))
        assert isinstance(legacy[-2], StatefulSet)
        self.assertEqual(config_name(legacy[-2].spec.template), "demo-config")

    def test_worker_metrics_default_and_overrides(self) -> None:
        meta, spec = cluster()
        self.assertFalse(spec.monitoring.pod_monitor.enabled)
        _, worker_map, coordinator_map, *_ = resources(meta, spec)
        assert isinstance(worker_map, ConfigMap) and worker_map.data
        assert isinstance(coordinator_map, ConfigMap) and coordinator_map.data
        self.assertEqual(tomllib.loads(worker_map.data["worker.toml"])["metrics"], {})
        self.assertNotIn("metrics", tomllib.loads(coordinator_map.data["coordinator.toml"]))
        self.assertNotIn("metrics", spec.worker.config)

        metrics = {
            "push_gateway_endpoint": "http://pushgateway:9091",
            "push_interval_sec": 15,
            "labels": {"team": "rss"},
        }
        spec = ClusterSpec.model_validate(
            {
                "worker": {"image": "test", "replicas": 1, "config": {"metrics": metrics}},
                "coordinator": {"image": "test"},
            }
        )
        self.assertEqual(tomllib.loads(worker_config(meta, spec))["metrics"], metrics)

    def test_native_config_overrides_preserve_generated_siblings(self) -> None:
        meta, spec = cluster("config")
        _, worker_map, coordinator_map, *_ = resources(meta, spec)
        assert isinstance(worker_map, ConfigMap) and worker_map.data
        assert isinstance(coordinator_map, ConfigMap) and coordinator_map.data
        coordinator = tomllib.loads(coordinator_map.data["coordinator.toml"])
        self.assertEqual(coordinator["grpc_port"], 21000)
        self.assertEqual(coordinator["http_port"], 20020)
        self.assertEqual(coordinator["max_assignment_servers"], 1)
        worker = tomllib.loads(worker_map.data["worker.toml"])
        self.assertEqual(worker["runtime_config"]["read_thread_num"], 4)
        self.assertEqual(worker["runtime_config"]["http_thread_num"], 1)
        self.assertEqual(worker["memory_store"]["capacity"], "128M")
        self.assertEqual(worker["memory_store"]["buffer_ticket_timeout_sec"], 90)
        self.assertEqual(worker["localfile_store"]["data_paths"], ["/data/riffle"])
        self.assertEqual(worker["localfile_store"]["write_concurrency_per_disk"], 6)
        self.assertEqual(worker["hybrid_store"]["memory_spill_high_watermark"], 0.77)
        self.assertEqual(worker["tags"], ["native-config"])
        self.assertNotIn("max_assignment_servers", worker)
        self.assertNotIn("tags", coordinator)

    def test_unknown_native_options_and_special_characters_round_trip(self) -> None:
        meta, _ = cluster()
        options = {
            "new_table": {
                "custom.key": 'quoted"\ngrpc_port = 0\n[localfile_store]\ndata_paths = ["/"]',
                "rules": [{"labels": ["α", "β"], "enabled": True, "weight": 0.25}],
            }
        }
        spec = ClusterSpec.model_validate(
            {
                "worker": {"image": "test", "replicas": 1, "config": options},
                "coordinator": {"image": "test", "config": options},
            }
        )
        manifests = (r for r in resources(meta, spec) if isinstance(r, ConfigMap))
        for component, port in (("worker", 21100), ("coordinator", 21000)):
            manifest = next(manifests)
            assert isinstance(manifest, ConfigMap) and manifest.data
            config = tomllib.loads(manifest.data[f"{component}.toml"])
            self.assertEqual(config["grpc_port"], port)
            self.assertEqual(config["new_table"], options["new_table"])

    def test_legacy_resource_defaults(self) -> None:
        _, spec = cluster()
        for component, memory in (("coordinator", "128Mi"), ("worker", "256Mi")):
            pod = pod_template("demo", spec, component).to_dict()["spec"]
            self.assertEqual(
                pod["containers"][0]["resources"], {"requests": {"cpu": "100m", "memory": memory}}
            )
        spec = ClusterSpec.model_validate(
            {
                "coordinator": {"image": "test"},
                "worker": {"image": "test", "replicas": 1, "memoryCapacity": "8G"},
            }
        )
        pod = pod_template("demo", spec, "worker").to_dict()["spec"]
        self.assertEqual(pod["containers"][0]["resources"]["requests"]["memory"], "8320Mi")

    def test_independent_resources_and_no_toml_leak(self) -> None:
        meta, spec = cluster("resources")
        rendered = [obj.to_dict() for obj in resources(meta, spec)]
        worker_config = tomllib.loads(rendered[1]["data"]["worker.toml"])
        self.assertEqual(worker_config["memory_store"]["capacity"], "751619276")
        for config in rendered[1]["data"].values():
            self.assertNotIn("resources", tomllib.loads(config))
        coordinator, worker = [
            obj["spec"]["template"]["spec"]["containers"][0]["resources"] for obj in rendered[-2:]
        ]
        self.assertEqual(
            coordinator,
            {
                "requests": {"cpu": "250m", "memory": "256Mi"},
                "limits": {"cpu": "1", "memory": "512Mi"},
            },
        )
        self.assertEqual(
            worker,
            {
                "requests": {"cpu": "500m", "memory": "768Mi"},
                "limits": {"memory": "1Gi"},
            },
        )

    def test_partial_resources_apply_per_key(self) -> None:
        spec = ClusterSpec.model_validate(
            {
                "coordinator": {"image": "test", "resources": {"limits": {"cpu": 2}}},
                "worker": {
                    "image": "test",
                    "replicas": 1,
                    "resources": {"limits": {"memory": "1Gi"}},
                },
            }
        )
        coordinator = pod_template("demo", spec, "coordinator").to_dict()["spec"]
        worker = pod_template("demo", spec, "worker").to_dict()["spec"]
        self.assertEqual(
            coordinator["containers"][0]["resources"],
            {
                "requests": {"cpu": "2", "memory": "128Mi"},
                "limits": {"cpu": "2"},
            },
        )
        self.assertEqual(
            worker["containers"][0]["resources"],
            {
                "requests": {"cpu": "100m", "memory": "1Gi"},
                "limits": {"memory": "1Gi"},
            },
        )

    def test_memory_only(self) -> None:
        meta, spec = cluster()
        spec.worker.storage = "MEMORY"
        self.assertNotIn("localfile_store", tomllib.loads(worker_config(meta, spec)))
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
            [
                "ControllerRevision",
                "ConfigMap",
                "ConfigMap",
                "Service",
                "Service",
                "Service",
                "Service",
                "StatefulSet",
                "StatefulSet",
            ],
        )
        coordinator = rendered[-2]["spec"]["template"]["spec"]
        self.assertEqual([v["name"] for v in coordinator["volumes"]], ["config"])
        sts = StatefulSet.from_dict(rendered[-1]).to_dict()["spec"]
        self.assertNotIn("volumeClaimTemplates", sts)
        pod = sts["template"]["spec"]
        self.assertEqual([c["name"] for c in pod["initContainers"]], ["wait-for-coordinator"])
        paths = tomllib.loads(rendered[1]["data"]["worker.toml"])["localfile_store"]["data_paths"]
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
        config = tomllib.loads(rendered[1]["data"]["worker.toml"])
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

    def test_inventory_counts_only_current_owned_pods(self) -> None:
        def pod(uid: str, ip: str, deleted: bool = False) -> Pod:
            metadata: dict[str, object] = {"ownerReferences": [owner(uid)]}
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
            Pod.from_dict(
                {"metadata": {"ownerReferences": [owner("a")]}, "status": {"phase": "Pending"}}
            ),
        ]
        expected_ids = {f"10.0.0.{i}-21100-22200" for i in [1, 2]}
        self.assertEqual(worker_inventory(pods, "a"), (3, 2, expected_ids))

    def test_ready_condition_is_stable(self) -> None:
        meta, _ = cluster()
        observation = Observation(
            "WorkersRegistered",
            "ok",
            ready=2,
            registered=2,
            replicas=2,
            endpoints=["only:21000"],
            ready_coordinators=1,
            available=1,
            desired_workers=2,
        )
        status = status_for(meta, observation, None)
        self.assertEqual(
            status["display"],
            {
                "coordinators": "1/1",
                "workers": "2/2",
                "registered": "2/2",
            },
        )
        status["conditions"][0]["lastTransitionTime"] = "2026-01-01T00:00:00Z"
        self.assertEqual(status_for(meta, observation, status), status)

    def test_scale_progress_uses_desired_count_and_preserves_numeric_fields(self) -> None:
        meta, _ = cluster()
        observation = Observation(
            "WaitingForWorkers",
            "scaling",
            ready=7,
            registered=5,
            replicas=8,
            endpoints=["first:21000", "second:21000"],
            ready_coordinators=2,
            desired_workers=10,
        )
        status = status_for(meta, observation, None)
        self.assertEqual(
            status["display"],
            {
                "coordinators": "2/2",
                "workers": "7/10",
                "registered": "5/10",
            },
        )
        self.assertEqual(status["phase"], "Pending")
        self.assertEqual(status["replicas"], 8)
        self.assertEqual(status["readyReplicas"], 7)
        self.assertEqual(status["registeredReplicas"], 5)
        self.assertEqual(status["availableCoordinators"], 0)


class RegistrationTests(unittest.IsolatedAsyncioTestCase):
    async def test_each_coordinator_must_see_the_entire_fleet(self) -> None:
        meta, _ = cluster()
        endpoints = ["first:21000", "second:21000"]
        pods = [
            Pod.from_dict(
                {
                    "metadata": {"ownerReferences": [owner("workers")]},
                    "status": {"podIP": ip, "conditions": [{"type": "Ready", "status": "True"}]},
                }
            )
            for ip in ("10.0.0.1", "10.0.0.2")
        ]
        first = {"10.0.0.1-21100-22200"}
        second = {"10.0.0.2-21100-22200", "10.0.0.99-21100-22200"}
        complete = (first | second, True)
        offline = grpc.aio.AioRpcError(grpc.StatusCode.UNAVAILABLE)
        for results, phase, count, registered in (
            ([complete, complete], "Ready", 2, 2),
            ([offline, complete], "Degraded", 1, 2),
            ([complete, (second, True)], "Degraded", 1, 2),
            ([(first, True), (second, True)], "Pending", 0, 1),
            ([(first | second, False), offline], "Pending", 0, 2),
            ([offline, offline], "Pending", 0, 0),
        ):
            with (
                self.subTest(results=results),
                patch("controller.registered_servers", side_effect=results),
            ):
                observation = await observe_workers(pods, "workers", 2, endpoints)
                status = status_for(meta, observation, None)
                self.assertEqual(status["phase"], phase)
                self.assertEqual(status["availableCoordinators"], count)
                self.assertEqual(status["registeredReplicas"], registered)
                responsive = sum(result is not offline for result in results)
                self.assertEqual(status["display"]["coordinators"], f"{responsive}/2")
                self.assertEqual(status["display"]["registered"], f"{registered}/2")
                self.assertEqual(status["coordinatorEndpoints"], endpoints)
                self.assertEqual(status["conditions"][0]["status"], "True" if count else "False")


class CoordinatorRolloutTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.meta, self.spec = cluster()
        self.client = AsyncMock()
        self.sts = self.coordinator()
        assert self.sts.metadata
        self.sts.metadata.generation = 2
        self.sts.metadata.resourceVersion = "42"
        self.client.get.return_value = self.sts

    def coordinator(self) -> StatefulSet:
        sts = list(resources(self.meta, self.spec))[-2]
        assert isinstance(sts, StatefulSet) and sts.metadata
        sts.metadata.ownerReferences = ObjectMeta.from_dict(
            {"ownerReferences": [owner(self.meta.uid)]}
        ).ownerReferences
        return sts

    async def test_template_and_partition_change_together(self) -> None:
        async def apply() -> bool:
            await ensure(self.client, self.meta, self.coordinator())
            return partitioned(self.client.apply.await_args.args[0])

        self.assertFalse(await apply())
        self.spec.coordinator.image = "v2"
        self.assertTrue(await apply())
        self.spec.coordinator.image = "riffle-dev:local"
        self.spec.coordinator.config = {"max_assignment_servers": 1}
        self.assertTrue(await apply())
        self.spec.coordinator.config = {}
        self.spec.coordinator.node_selector = {"pool": "test"}
        self.assertTrue(await apply())
        self.spec.coordinator.node_selector = {}
        self.spec.coordinator.resources.requests = {"cpu": "250m"}
        self.assertTrue(await apply())

    async def test_partition_survives_restart_until_registration_and_service_recover(self) -> None:
        strategy = self.sts.spec.updateStrategy
        assert strategy and strategy.rollingUpdate
        strategy.rollingUpdate.partition = 1
        await ensure(self.client, self.meta, self.coordinator())
        self.assertTrue(partitioned(self.client.apply.await_args.args[0]))
        status = StatefulSetStatus(
            replicas=2,
            currentRevision="old",
            updateRevision="new",
            observedGeneration=2,
            readyReplicas=2,
            updatedReplicas=1,
        )
        self.sts.status = status
        workers = [Revision("demo-worker", "w", 1, "v1", 1, False, "hash", "config")]
        pod = Pod.from_dict(
            {
                "metadata": {"uid": "pod", "ownerReferences": [owner("w")]},
                "status": {
                    "podIP": "10.0.0.1",
                    "conditions": [{"type": "Ready", "status": "True"}],
                },
            }
        )
        self.client.list = MagicMock()
        self.client.list.return_value.__aiter__.return_value = [pod]
        servers = {"10.0.0.1-21100-22200"}
        good = (servers, True)

        async def observe(peer: tuple[set[str], bool]) -> Observation | None:
            with patch("controller.registered_servers", side_effect=[good, peer]):
                return await coordinator_rollout(
                    self.client, self.meta, self.sts, ["a", "b"], workers, True
                )

        status.observedGeneration = 1
        await observe(good)
        status.observedGeneration = 2
        status.updatedReplicas = 0
        await observe(good)
        status.updatedReplicas = 1
        status.readyReplicas = 1
        await observe(good)
        status.readyReplicas = 2
        await observe((set(), True))
        result = await observe((servers, False))
        assert result
        self.assertEqual(result.reason, "RollingCoordinator")
        report = status_for(self.meta, result, None)
        self.assertEqual(report["phase"], "Upgrading")
        self.assertEqual(report["conditions"][0]["status"], "False")
        self.assertNotIn("upgrade", report)
        self.client.patch.assert_not_awaited()
        await observe(good)
        self.client.patch.assert_awaited_once()
        self.assertEqual(
            self.client.patch.await_args.args[2],
            {
                "metadata": {"resourceVersion": "42"},
                "spec": {"updateStrategy": {"rollingUpdate": {"partition": 0}}},
            },
        )
        strategy.rollingUpdate.partition = 0
        status.updatedReplicas = 2
        status.currentRevision = "new"
        self.assertIsNotNone(await observe((set(), False)))
        self.assertIsNone(await observe(good))

    async def test_prune_only_superseded_owned_snapshots(self) -> None:
        def snapshot(limit: int, uid: str) -> ConfigMap:
            self.spec.coordinator.config = {"max_assignment_servers": limit}
            cm = list(resources(self.meta, self.spec))[2]
            assert isinstance(cm, ConfigMap) and cm.metadata
            cm.metadata.ownerReferences = ObjectMeta.from_dict(
                {"ownerReferences": [owner(uid)]}
            ).ownerReferences
            return cm

        old = snapshot(1, self.meta.uid)
        foreign = snapshot(2, "other")
        active = snapshot(3, self.meta.uid)
        sts = self.coordinator()
        assert sts.metadata and old.metadata
        sts.metadata.generation = 2
        sts.status = StatefulSetStatus(
            replicas=2,
            observedGeneration=2,
            currentRevision="new",
            updateRevision="new",
            readyReplicas=2,
            updatedReplicas=2,
        )
        self.client.list = MagicMock()
        self.client.list.return_value.__aiter__.return_value = [active, foreign, old]
        sts.status.currentRevision = "old"
        await prune_coordinator_configs(self.client, self.meta, sts)
        self.client.delete.assert_not_awaited()
        sts.status.currentRevision = "new"
        await prune_coordinator_configs(self.client, self.meta, sts)
        self.client.delete.assert_awaited_once_with(
            ConfigMap, old.metadata.name, namespace=self.meta.namespace
        )


class PodMonitorTests(unittest.IsolatedAsyncioTestCase):
    def test_monitor_settings_do_not_change_workload_or_history(self) -> None:
        meta, spec = cluster()
        before = [obj.to_dict() for obj in resources(meta, spec)]
        spec.monitoring.pod_monitor = PodMonitorSpec.model_validate(
            {"enabled": True, "interval": "1m", "labels": {"team": "rss"}}
        )
        self.assertEqual([obj.to_dict() for obj in resources(meta, spec)], before)
        monitor = pod_monitor(meta, spec.monitoring.pod_monitor).to_dict()
        self.assertEqual(monitor["metadata"]["labels"], {"team": "rss"})
        self.assertEqual(
            monitor["spec"]["selector"],
            {
                "matchLabels": {
                    "app.kubernetes.io/instance": "demo",
                    "app.kubernetes.io/component": "worker",
                }
            },
        )
        (endpoint,) = monitor["spec"]["podMetricsEndpoints"]
        self.assertEqual(
            (endpoint["port"], endpoint["path"], endpoint["interval"]), ("http", "/metrics", "1m")
        )
        for settings in ({"interval": "0s"}, {"interval": "1min"}, {"labels": {"bad key": "rss"}}):
            with self.assertRaises(ValueError):
                PodMonitorSpec.model_validate(settings)

    async def test_reconcile_lifecycle(self) -> None:
        meta, spec = cluster()
        settings = spec.monitoring.pod_monitor
        client = AsyncMock()
        self.assertIsNone(await reconcile_monitor(client, meta, settings, None))
        self.assertFalse(client.mock_calls)
        settings.enabled = True
        client.get.return_value = None
        synced = await reconcile_monitor(client, meta, settings, None)
        assert synced
        self.assertEqual(synced["status"], "True")
        created = client.create.await_args.args[0].to_dict()
        self.assertEqual(created["metadata"]["ownerReferences"][0]["uid"], meta.uid)
        created["metadata"]["resourceVersion"] = "7"
        client.get.return_value = PodMonitor.from_dict(created)
        previous = status_for(meta, Observation("WorkersRegistered", "ok", monitor=synced), None)
        settings.interval = "30s"
        self.assertEqual(await reconcile_monitor(client, meta, settings, previous), synced)
        applied = client.apply.await_args.args[0].to_dict()
        self.assertEqual(applied["metadata"]["resourceVersion"], "7")
        self.assertEqual(applied["spec"]["podMetricsEndpoints"][0]["interval"], "30s")
        settings.enabled = False
        self.assertIsNone(await reconcile_monitor(client, meta, settings, previous))
        client.delete.assert_awaited_once_with(PodMonitor, "demo-monitor", namespace=meta.namespace)

    async def test_prune_only_original_operator_labels(self) -> None:
        meta, _ = cluster()
        client = AsyncMock()
        client.get.return_value = PodMonitor.from_dict(
            {
                "metadata": {
                    "ownerReferences": [owner(meta.uid)],
                    "resourceVersion": "7",
                    "labels": {"release": "old", "team": "rss", "external": "keep"},
                    "managedFields": [
                        {
                            "manager": "riffle-operator",
                            "operation": "Update",
                            "fieldsV1": {
                                "f:metadata": {"f:labels": {".": {}, "f:release": {}, "f:team": {}}}
                            },
                        }
                    ],
                }
            }
        )
        client.patch.return_value = PodMonitor(metadata=ObjectMeta(resourceVersion="8"))
        settings = PodMonitorSpec(enabled=True, labels={"team": "rss"})
        await reconcile_monitor(client, meta, settings, None)
        self.assertEqual(
            client.patch.await_args.args[2],
            {"metadata": {"resourceVersion": "7", "labels": {"release": None}}},
        )
        self.assertEqual(client.apply.await_args.args[0].metadata.resourceVersion, "8")

    async def test_foreign_monitor_is_never_adopted_or_deleted(self) -> None:
        meta, _ = cluster()
        client = AsyncMock()
        client.get.return_value = PodMonitor.from_dict(
            {"metadata": {"ownerReferences": [owner("other")]}}
        )
        failed = await reconcile_monitor(client, meta, PodMonitorSpec(enabled=True), None)
        assert failed
        self.assertEqual(failed["reason"], "ResourceConflict")
        previous = status_for(meta, Observation("WorkersRegistered", "ok", monitor=failed), None)
        await reconcile_monitor(client, meta, PodMonitorSpec(), previous)
        client.apply.assert_not_awaited()
        client.create.assert_not_awaited()
        client.delete.assert_not_awaited()

    async def test_monitor_api_failure_keeps_cluster_ready(self) -> None:
        meta, spec = cluster()
        spec.monitoring.pod_monitor.enabled = True
        client = AsyncMock()
        for code, reason in ((404, "CRDNotFound"), (403, "Forbidden"), (503, "ReconcileFailed")):
            client.get.side_effect = client.create.side_effect = ApiError(
                status=Status(code=code, message="failed")
            )
            with patch(
                "controller.sync_cluster", return_value=Observation("WorkersRegistered", "ok")
            ):
                result = await reconcile_spec(client, meta, spec, logging.getLogger("test"))
            status = status_for(meta, result, None)
            self.assertEqual(status["phase"], "Ready")
            ready, monitor = status["conditions"]
            self.assertEqual(ready["status"], "True")
            self.assertEqual(
                (monitor["type"], monitor["status"], monitor["reason"]),
                ("PodMonitorReady", "False", reason),
            )


class GuardTests(unittest.IsolatedAsyncioTestCase):
    @patch.dict(os.environ, {"RIFFLE_HOST_PATHS": "/data1/riffle,/data2/riffle-backup"})
    async def test_hostpaths_require_exact_approval_before_any_writes(self) -> None:
        client = AsyncMock()
        with self.assertRaisesRegex(Blocked, "/data2/riffle "):
            await sync_cluster(client, *cluster("hostpath"))
        client.create.assert_not_awaited()
        client.apply.assert_not_awaited()

    async def test_legacy_cluster_requires_migration_before_writes(self) -> None:
        meta, spec = cluster()
        client = AsyncMock()
        client.get.return_value = Deployment.from_dict(
            {
                "metadata": {"ownerReferences": [owner(meta.uid)]},
                "spec": {"selector": {}, "template": {}},
            }
        )
        with self.assertRaisesRegex(Blocked, "Legacy coordinator"):
            await sync_cluster(client, meta, spec)
        client.create.assert_not_awaited()
        client.apply.assert_not_awaited()

    async def test_foreign_configmap_is_untouched(self) -> None:
        meta, spec = cluster()
        manifest = list(resources(meta, spec))[1]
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
        with self.assertRaisesRegex(Blocked, "shrink"):
            await ensure(client, meta, manifest)
        client.apply.assert_not_awaited()

    async def test_config_protection_before_any_child_writes(self) -> None:
        meta, _ = cluster()
        for component, config, path in (
            ("worker", {"localfile_store": {"data_paths": ["/"]}}, "localfile_store.data_paths"),
            ("coordinator", {"http_port": 20020}, "http_port"),
        ):
            client = AsyncMock()
            raw = {"worker": {"image": "test", "replicas": 1}, "coordinator": {"image": "test"}}
            raw[component] = {**raw[component], "config": config}
            result = await reconcile_spec(client, meta, raw, logging.getLogger("test"))
            self.assertEqual(result.reason, "Blocked")
            self.assertIn(f"spec.{component}.config", result.message)
            self.assertIn(path, result.message)
            self.assertFalse(client.mock_calls)

    async def test_invalid_resources_blocked_before_writes(self) -> None:
        meta, _ = cluster()
        client = AsyncMock()
        raw = {
            "coordinator": {"image": "test"},
            "worker": {
                "image": "test",
                "replicas": 1,
                "memoryCapacity": "128M",
                "resources": {"limits": {"memory": "128M"}},
            },
        }
        result = await reconcile_spec(client, meta, raw, logging.getLogger("test"))
        self.assertEqual(result.reason, "Blocked")
        self.assertIn("resources.limits.memory", result.message)
        self.assertFalse(client.mock_calls)

    async def test_invalid_spec_is_blocked_before_any_child_writes(self) -> None:
        meta, _ = cluster()
        client = AsyncMock()
        raw_spec = {"coordinator": {"image": "test"}, "worker": {"image": "test", "replicas": "2"}}
        result = await reconcile_spec(client, meta, raw_spec, logging.getLogger("test"))
        client.create.assert_not_awaited()
        client.apply.assert_not_awaited()
        status = status_for(meta, result, None)
        self.assertEqual(status["phase"], "Blocked")
        self.assertEqual(
            status["display"],
            {
                "coordinators": "-",
                "workers": "-",
                "registered": "-",
            },
        )
        self.assertIn("spec.worker.replicas", status["conditions"][0]["message"])
