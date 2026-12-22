import unittest
from pathlib import Path

import yaml
from pydantic import ValidationError

from models import ClusterSpec, CoordinatorSpec, EphemeralDisk, WorkerSpec


class ModelTests(unittest.TestCase):
    def test_worker_defaults_and_bounds_match_crd(self) -> None:
        crd = yaml.safe_load(Path("deploy/crd.yaml").read_text())
        root = crd["spec"]["versions"][0]["schema"]["openAPIV3Schema"]
        worker = root["properties"]["spec"]["properties"]["worker"]["properties"]
        defaults = WorkerSpec(replicas=1)
        self.assertEqual(defaults.storage, worker["storage"]["default"])
        self.assertEqual(defaults.memory_capacity, worker["memoryCapacity"]["default"])
        self.assertIsNone(defaults.disks)
        for key, offset in (("minimum", -1), ("maximum", 1)):
            bound = worker["replicas"][key]
            self.assertEqual(WorkerSpec(replicas=bound).replicas, bound)
            with self.assertRaises(ValidationError):
                WorkerSpec(replicas=bound + offset)

    def test_strict_input_and_unknown_fields(self) -> None:
        for invalid in ("2", True, 2.0, None):
            with self.subTest(value=invalid), self.assertRaises(ValidationError):
                WorkerSpec.model_validate({"replicas": invalid})
        for field in ({"replica": 2}, {"memoryCapacity": "8Gi"}, {"storage": "SSD"}):
            with self.subTest(field=field), self.assertRaises(ValidationError):
                WorkerSpec.model_validate({"replicas": 2, **field})
        with self.assertRaises(ValidationError):
            ClusterSpec.model_validate({"image": "test", "worker": {"replicas": 1}, "typo": 0})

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
                            model.model_validate({**spec, "config": override})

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
                CoordinatorSpec.model_validate({"config": invalid})
        for key in ("runtime_config", "urpc_config", "memory_store", "localfile_store"):
            with self.subTest(key=key), self.assertRaisesRegex(ValidationError, "nested object"):
                WorkerSpec.model_validate({"replicas": 1, "config": {key: []}})
        with self.assertRaisesRegex(ValidationError, "MEMORY_LOCALFILE"):
            WorkerSpec.model_validate(
                {"replicas": 1, "storage": "MEMORY", "config": {"localfile_store": {}}}
            )

    def test_resource_quantity_comparison(self) -> None:
        spec = CoordinatorSpec.model_validate(
            {
                "resources": {
                    "requests": {"cpu": "1500m", "memory": "1.5Gi"},
                    "limits": {"cpu": "1.5", "memory": "1536Mi"},
                }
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
                    {"resources": {"requests": {key: request}, "limits": {key: limit}}}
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
                            "replicas": 1,
                            "memoryCapacity": "1G",
                            "resources": {section: {"memory": value}},
                        }
                    )
        # Riffle's 1G is decimal, while Kubernetes 1Gi is binary.
        worker = WorkerSpec.model_validate(
            {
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
                CoordinatorSpec.model_validate({"resources": invalid})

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
                WorkerSpec.model_validate({"replicas": 1, "disks": disks})
        with self.assertRaises(ValidationError):
            WorkerSpec.model_validate({"replicas": 1, "storage": "MEMORY", "disks": [claim]})

    def test_quantity_and_yaml_keys(self) -> None:
        data = {"type": "ephemeral", "storageClassName": "standard"}
        for size in ("512Mi", "100Gi", "1Ti", "1.5Gi", "2e9", "100M"):
            disk = EphemeralDisk.model_validate({**data, "size": size})
            self.assertEqual(disk.model_dump(by_alias=True), {**data, "size": size})
        for invalid in ("0", "0Gi", "0.0e9", "-1Gi", "1GB", "abc", "", 10):
            with self.subTest(size=invalid), self.assertRaises(ValidationError):
                EphemeralDisk.model_validate({**data, "size": invalid})
