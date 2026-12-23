import unittest
from pathlib import Path

import yaml
from pydantic import ValidationError

from models import ClusterSpec, CoordinatorSpec, EphemeralDisk, WorkerSpec


class ModelTests(unittest.TestCase):
    def test_required_component_images_match_crd(self) -> None:
        crd = yaml.safe_load(Path("deploy/crd.yaml").read_text())
        root = crd["spec"]["versions"][0]["schema"]["openAPIV3Schema"]
        schema = root["properties"]["spec"]
        self.assertNotIn("image", schema["properties"])
        for name, model in (("coordinator", CoordinatorSpec), ("worker", WorkerSpec)):
            component = schema["properties"][name]
            self.assertIn(name, schema["required"])
            self.assertIn("image", component["required"])
            fields = {"replicas": 1} if name == "worker" else {}
            with self.assertRaisesRegex(ValidationError, "image"):
                model.model_validate(fields)
            for image in (None, "", " ", "one two", 42):
                with self.subTest(component=name, image=image), self.assertRaises(ValidationError):
                    model.model_validate({**fields, "image": image})
        with self.assertRaisesRegex(ValidationError, "Extra inputs"):
            ClusterSpec.model_validate(
                {
                    "image": "shared",
                    "coordinator": {"image": "control"},
                    "worker": {"image": "data", "replicas": 2},
                }
            )

    def test_coordinator_defaults_and_placement(self) -> None:
        crd = yaml.safe_load(Path("deploy/crd.yaml").read_text())
        root = crd["spec"]["versions"][0]["schema"]["openAPIV3Schema"]
        fields = root["properties"]["spec"]["properties"]["coordinator"]["properties"]
        defaults = CoordinatorSpec(image="test")
        self.assertEqual(defaults.replicas, fields["replicas"]["default"])
        self.assertEqual(defaults.pod_anti_affinity, fields["podAntiAffinity"]["default"])
        for replicas in (0, 3, "2", True):
            with self.subTest(replicas=replicas), self.assertRaises(ValidationError):
                CoordinatorSpec.model_validate({"image": "test", "replicas": replicas})
        for placement in ("preferred", "disabled"):
            with self.assertRaisesRegex(ValidationError, "podAntiAffinity"):
                CoordinatorSpec.model_validate({"image": "test", "podAntiAffinity": placement})

    def test_worker_defaults_and_bounds_match_crd(self) -> None:
        crd = yaml.safe_load(Path("deploy/crd.yaml").read_text())
        root = crd["spec"]["versions"][0]["schema"]["openAPIV3Schema"]
        worker = root["properties"]["spec"]["properties"]["worker"]["properties"]
        defaults = WorkerSpec(image="test", replicas=1)
        self.assertEqual(defaults.storage, worker["storage"]["default"])
        self.assertNotIn("default", worker["memoryCapacity"])
        self.assertIsNone(defaults.memory_capacity)
        self.assertEqual(defaults.default_memory_request, "256Mi")
        self.assertEqual(defaults.store_capacity, str(256 * 1024**2 * 7 // 10))
        self.assertIsNone(defaults.disks)
        for key, offset in (("minimum", -1), ("maximum", 1)):
            bound = worker["replicas"][key]
            self.assertEqual(WorkerSpec(image="test", replicas=bound).replicas, bound)
            with self.assertRaises(ValidationError):
                WorkerSpec(image="test", replicas=bound + offset)

    def test_strict_input_and_unknown_fields(self) -> None:
        for invalid in ("2", True, 2.0, None):
            with self.subTest(value=invalid), self.assertRaises(ValidationError):
                WorkerSpec.model_validate({"image": "test", "replicas": invalid})
        for field in ({"replica": 2}, {"memoryCapacity": "8Gi"}, {"storage": "SSD"}):
            with self.subTest(field=field), self.assertRaises(ValidationError):
                WorkerSpec.model_validate({"image": "test", "replicas": 2, **field})
        with self.assertRaises(ValidationError):
            ClusterSpec.model_validate(
                {
                    "coordinator": {"image": "test"},
                    "worker": {"image": "test", "replicas": 1},
                    "typo": 0,
                }
            )

    def test_config_protection_matches_crd(self) -> None:
        crd = yaml.safe_load(Path("deploy/crd.yaml").read_text())
        root = crd["spec"]["versions"][0]["schema"]["openAPIV3Schema"]
        components = root["properties"]["spec"]["properties"]
        for name, model in (("worker", WorkerSpec), ("coordinator", CoordinatorSpec)):
            schema = components[name]["properties"]["config"]
            for path in model.protected:
                with self.subTest(component=name, path=path):
                    key, _, child = path.partition(".")
                    field = schema["properties"][key]
                    config: dict[str, object] = {key: False}
                    if child:
                        field = field["properties"][child]
                        config = {key: {child: False}}
                    self.assertEqual(field["x-kubernetes-validations"][0]["rule"], "false")
                    self.assertEqual(schema["properties"][path], field)
                    for override in (config, {path: None}):
                        spec = {"replicas": 1} if name == "worker" else {}
                        with self.assertRaisesRegex(ValidationError, "protected"):
                            model.model_validate({"image": "test", **spec, "config": override})

    def test_invalid_native_config(self) -> None:
        for invalid in (
            None,
            ["a"],
            {"key": None},
            {"nested": {"list": [None]}},
            {"value": float("inf")},
            {"value": float("nan")},
            {3: "invalid key"},
        ):
            with self.subTest(value=invalid), self.assertRaises(ValidationError):
                CoordinatorSpec.model_validate({"image": "test", "config": invalid})
        for key in ("runtime_config", "urpc_config", "memory_store", "localfile_store"):
            with self.subTest(key=key), self.assertRaisesRegex(ValidationError, "nested object"):
                WorkerSpec.model_validate({"image": "test", "replicas": 1, "config": {key: []}})
        with self.assertRaisesRegex(ValidationError, "MEMORY_LOCALFILE"):
            WorkerSpec.model_validate(
                {
                    "image": "test",
                    "replicas": 1,
                    "storage": "MEMORY",
                    "config": {"localfile_store": {}},
                }
            )

    def test_resource_quantity_comparison(self) -> None:
        spec = CoordinatorSpec.model_validate(
            {
                "image": "test",
                "resources": {
                    "requests": {"cpu": "1500m", "memory": "1.5Gi"},
                    "limits": {"cpu": "1.5", "memory": "1536Mi"},
                },
            }
        )
        self.assertEqual(spec.resources.requests["memory"], "1.5Gi")
        for key, request, limit in (
            ("cpu", 2, "1900m"),
            ("cpu", "1.0001", 1),
            ("memory", "1Gi", "1G"),
            ("memory", "2E9", "1500M"),
        ):
            with (
                self.subTest(key=key, request=request),
                self.assertRaisesRegex(
                    ValidationError, f"requests.{key} must not exceed limits.{key}"
                ),
            ):
                CoordinatorSpec.model_validate(
                    {
                        "image": "test",
                        "resources": {"requests": {key: request}, "limits": {key: limit}},
                    }
                )

    def test_worker_capacity_uses_limit_then_request(self) -> None:
        for resources, ratio, expected in (
            ({"limits": {"memory": "1Gi"}}, None, 751_619_276),
            ({"requests": {"memory": "512Mi"}}, 0.6, 322_122_547),
            ({"requests": {"memory": "800M"}, "limits": {"memory": "1G"}}, None, 700_000_000),
            ({"requests": {"memory": "512Mi"}, "limits": {"memory": "1Gi"}}, 0.4, 429_496_729),
            ({"limits": {"memory": "1.5Gi"}}, 0.29, 467_077_693),
            ({"requests": {"memory": 1_000_000_000}}, 0.29, 290_000_000),
            ({}, 0.5, 134_217_728),
        ):
            with self.subTest(resources=resources, ratio=ratio):
                spec: dict[str, object] = {"image": "test", "replicas": 1, "resources": resources}
                if ratio is not None:
                    spec["memoryCapacityRatio"] = ratio
                self.assertEqual(WorkerSpec.model_validate(spec).store_capacity, str(expected))

    def test_invalid_capacity_ratio(self) -> None:
        for ratio in (0, 1, -0.1, 70, "0.7", True, float("nan"), float("inf")):
            with self.subTest(ratio=ratio), self.assertRaises(ValidationError):
                WorkerSpec.model_validate(
                    {"image": "test", "replicas": 1, "memoryCapacityRatio": ratio}
                )
        with self.assertRaisesRegex(ValidationError, "mutually exclusive"):
            WorkerSpec.model_validate(
                {
                    "image": "test",
                    "replicas": 1,
                    "memoryCapacity": "128M",
                    "memoryCapacityRatio": 0.7,
                }
            )
        with self.assertRaisesRegex(ValidationError, "at least one byte"):
            WorkerSpec.model_validate(
                {"image": "test", "replicas": 1, "memoryCapacityRatio": 1e-12}
            )
        with self.assertRaisesRegex(ValidationError, "requests.memory must exceed"):
            WorkerSpec.model_validate(
                {
                    "image": "test",
                    "replicas": 1,
                    "resources": {"limits": {"memory": "1Gi"}, "requests": {"memory": "512Mi"}},
                }
            )

    def test_worker_memory_must_leave_room_for_the_process(self) -> None:
        for section in ("requests", "limits"):
            for value in ("1G", "1000M", "1e9", 1_000_000_000, "900Mi"):
                with (
                    self.subTest(section=section, value=value),
                    self.assertRaisesRegex(
                        ValidationError, f"resources.{section}.memory must exceed memoryCapacity"
                    ),
                ):
                    WorkerSpec.model_validate(
                        {
                            "image": "test",
                            "replicas": 1,
                            "memoryCapacity": "1G",
                            "resources": {section: {"memory": value}},
                        }
                    )
        # Riffle's 1G is decimal, while Kubernetes 1Gi is binary.
        worker = WorkerSpec.model_validate(
            {
                "image": "test",
                "replicas": 1,
                "memoryCapacity": "1G",
                "resources": {"requests": {"memory": "1Gi"}},
            }
        )
        self.assertEqual(worker.resources.requests["memory"], "1Gi")

    def test_resource_fields_are_strict(self) -> None:
        for invalid in (
            {"request": {"cpu": 1}},
            {"requests": {"gpu": "1"}},
            {"requests": {"cpu": True}},
            {"requests": {"cpu": "0.5m"}},
            {"limits": {"memory": 0}},
            {"limits": {"memory": "-1Gi"}},
            {"requests": {"memory": "10GB"}},
            {"requests": {"cpu": "NaN"}},
            {"limits": {"memory": None}},
            {"requests": []},
        ):
            with self.subTest(invalid=invalid), self.assertRaises(ValidationError):
                CoordinatorSpec.model_validate({"image": "test", "resources": invalid})

    def test_invalid_disks(self) -> None:
        host = {"type": "hostPath", "path": "/data1/riffle"}
        claim = {"type": "ephemeral", "storageClassName": "standard", "size": "1Gi"}
        for disks in (
            [],
            [claim] * 33,
            [host, host],
            [{"type": "other"}],
            [{**host, "path": "/data1/../etc"}],
            [{**host, "size": "1Gi"}],
            [{**claim, "path": "/data"}],
            [{**claim, "storageClassName": "BAD!"}],
            [{"type": "ephemeral", "size": "1Gi"}],
            [{"type": "ephemeral", "storageClassName": "standard"}],
        ):
            with self.subTest(disks=disks), self.assertRaises(ValidationError):
                WorkerSpec.model_validate({"image": "test", "replicas": 1, "disks": disks})
        with self.assertRaises(ValidationError):
            WorkerSpec.model_validate(
                {"image": "test", "replicas": 1, "storage": "MEMORY", "disks": [claim]}
            )

    def test_quantity_and_yaml_keys(self) -> None:
        data = {"type": "ephemeral", "storageClassName": "standard"}
        for size in ("512Mi", "100Gi", "1Ti", "1.5Gi", "2e9", "100M"):
            disk = EphemeralDisk.model_validate({**data, "size": size})
            self.assertEqual(disk.model_dump(by_alias=True), {**data, "size": size})
        for invalid in ("0", "0Gi", "0.0e9", "-1Gi", "1GB", "abc", "", 10):
            with self.subTest(size=invalid), self.assertRaises(ValidationError):
                EphemeralDisk.model_validate({**data, "size": invalid})
