import unittest
from pathlib import Path

import yaml
from pydantic import ValidationError

from models import ClusterSpec, EphemeralDisk, WorkerSpec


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
