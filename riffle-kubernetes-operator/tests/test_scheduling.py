import unittest
from pathlib import Path

import yaml
from lightkube.resources.core_v1 import Pod
from pydantic import ValidationError

from controller import scheduling_failure
from models import ClusterSpec, CoordinatorSpec, WorkerSpec
from resources import labels, pod_template


class SchedulingTests(unittest.TestCase):
    def test_only_coordinators_require_distinct_hosts_by_default(self) -> None:
        spec = ClusterSpec(
            coordinator=CoordinatorSpec(image="test"), worker=WorkerSpec(image="test", replicas=1)
        )
        worker = pod_template("demo", spec, "worker").to_dict()["spec"]
        self.assertTrue(
            {"nodeSelector", "tolerations", "affinity", "topologySpreadConstraints"}.isdisjoint(
                worker
            )
        )
        coordinator = pod_template("demo", spec, "coordinator").to_dict()["spec"]
        self.assertEqual(
            coordinator["affinity"]["podAntiAffinity"][
                "requiredDuringSchedulingIgnoredDuringExecution"
            ],
            [
                {
                    "topologyKey": "kubernetes.io/hostname",
                    "labelSelector": {
                        "matchLabels": labels("demo", "coordinator"),
                    },
                }
            ],
        )

    def test_independent_placement_and_cluster_scoped_selectors(self) -> None:
        example = yaml.safe_load(Path("deploy/scheduling.yaml").read_text())
        example["spec"]["coordinator"] = {
            "image": "test",
            "replicas": 1,
            "nodeSelector": {
                "cloud.google.com/compute-class": "control",
                "kubernetes.io/arch": "amd64",
            },
            "tolerations": [
                {
                    "key": "control",
                    "operator": "Exists",
                    "effect": "NoExecute",
                    "tolerationSeconds": 0,
                }
            ],
            "podAntiAffinity": "preferred",
        }
        spec = ClusterSpec.model_validate(example["spec"])
        coordinator = pod_template("demo", spec, "coordinator").to_dict()["spec"]
        worker = pod_template("demo", spec, "worker").to_dict()["spec"]
        for component, pod in (("coordinator", coordinator), ("worker", worker)):
            self.assertEqual(pod["nodeSelector"], example["spec"][component]["nodeSelector"])
            self.assertEqual(pod["tolerations"], example["spec"][component]["tolerations"])
        self.assertNotIn("topologySpreadConstraints", coordinator)
        preferred = coordinator["affinity"]["podAntiAffinity"][
            "preferredDuringSchedulingIgnoredDuringExecution"
        ]
        self.assertEqual(
            preferred[0]["podAffinityTerm"]["labelSelector"]["matchLabels"],
            labels("demo", "coordinator"),
        )
        required = worker["affinity"]["podAntiAffinity"][
            "requiredDuringSchedulingIgnoredDuringExecution"
        ]
        self.assertEqual(
            required,
            [
                {
                    "topologyKey": "kubernetes.io/hostname",
                    "labelSelector": {"matchLabels": labels("demo", "worker")},
                }
            ],
        )
        self.assertEqual(
            worker["topologySpreadConstraints"],
            [
                {
                    "topologyKey": "topology.kubernetes.io/zone",
                    "maxSkew": 1,
                    "whenUnsatisfiable": "ScheduleAnyway",
                    "labelSelector": {"matchLabels": labels("demo", "worker")},
                    "nodeTaintsPolicy": "Honor",
                }
            ],
        )

    def test_strict_spread_and_default_toleration(self) -> None:
        spec = ClusterSpec.model_validate(
            {
                "coordinator": {"image": "test"},
                "worker": {
                    "image": "test",
                    "replicas": 1,
                    "nodeSelector": {"example.com/batch": ""},
                    "tolerations": [{"key": "pool", "value": "batch"}],
                    "topologySpreadConstraints": [
                        {
                            "topologyKey": "rack",
                            "whenUnsatisfiable": "DoNotSchedule",
                            "minDomains": 2,
                        },
                        {"topologyKey": "rack"},
                    ],
                },
            }
        )
        pod = pod_template("test", spec, "worker").to_dict()["spec"]
        self.assertEqual(
            pod["tolerations"], [{"key": "pool", "operator": "Equal", "value": "batch"}]
        )
        hard, soft = pod["topologySpreadConstraints"]
        self.assertEqual(hard["minDomains"], 2)
        self.assertEqual(hard["maxSkew"], 1)
        self.assertEqual(soft["whenUnsatisfiable"], "ScheduleAnyway")
        self.assertNotIn("minDomains", soft)

    def test_invalid_scheduling_fields(self) -> None:
        for invalid in (
            {"nodeSelector": {"bad key": "a"}},
            {"nodeSelector": {"UPPER.example/key": "a"}},
            {"nodeSelector": {"pool": "a/b"}},
            {"nodeSelector": {"pool": True}},
            {"tolerations": [{}]},
            {"tolerations": [{"operator": "Exists", "value": "pool"}]},
            {"tolerations": [{"key": "pool", "effect": "NoSchedule", "tolerationSeconds": 5}]},
            {"tolerations": [{"key": "pool", "effect": "NoExecute", "tolerationSeconds": -1}]},
            {"tolerations": [{"key": "pool", "effect": "NoScheduling"}]},
            {"podAntiAffinity": "sometimes"},
            {"topologySpreadConstraints": [{"topologyKey": "rack", "minDomains": 2}]},
            {"topologySpreadConstraints": [{"topologyKey": "rack", "maxSkew": 0}]},
            {"topologySpreadConstraints": [{"topologyKey": "rack"}] * 2},
            {"topologySpreadConstraints": [{"topologyKey": "bad/key/name"}]},
            {"topologySpreadConstraints": [{"topologyKey": "rack", "labelSelector": {}}]},
        ):
            with self.subTest(invalid=invalid), self.assertRaises(ValidationError):
                CoordinatorSpec.model_validate({"image": "test", **invalid})

    def test_only_report_live_unschedulable_pods(self) -> None:
        pod = Pod.from_dict(
            {
                "metadata": {"name": "worker-0"},
                "status": {
                    "conditions": [
                        {
                            "type": "PodScheduled",
                            "status": "False",
                            "reason": "Unschedulable",
                            "message": "no matching nodes",
                        }
                    ]
                },
            }
        )
        self.assertEqual(scheduling_failure(pod), "worker-0: no matching nodes")
        assert pod.metadata
        pod.metadata.deletionTimestamp = "2026-01-01T00:00:00Z"
        self.assertIsNone(scheduling_failure(pod))
