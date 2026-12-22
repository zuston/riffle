"""Validate the RiffleCluster fields used by the controller before writing child resources."""

import re
from typing import Annotated, ClassVar, Literal, Self, TypedDict

from pydantic import BaseModel, ConfigDict, Field, FiniteFloat, field_validator, model_validator


class ClusterMetadata(BaseModel):
    # The API server also supplies labels, managedFields, annotations, etc.
    model_config = ConfigDict(strict=True)
    name: str = Field(pattern=r"^[a-z]([-a-z0-9]{0,46}[a-z0-9])?$")
    namespace: str = Field(min_length=1)
    uid: str = Field(min_length=1)
    generation: int


class SpecModel(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid")


class HostPathDisk(SpecModel):
    type: Literal["hostPath"]
    path: str = Field(max_length=256, pattern=r"^(/[a-zA-Z0-9_-][a-zA-Z0-9_.-]*)+$")


class EphemeralDisk(SpecModel):
    type: Literal["ephemeral"]
    storage_class_name: str = Field(
        alias="storageClassName",
        max_length=253,
        pattern=r"^[a-z0-9]([-a-z0-9]*[a-z0-9])?([.][a-z0-9]([-a-z0-9]*[a-z0-9])?)*$",
    )
    size: str = Field(max_length=64)

    @field_validator("size")
    @classmethod
    def positive_quantity(cls, value: str) -> str:
        # Preserve the original Kubernetes quantity (including fractional and exponent forms).
        match = re.fullmatch(
            r"\+?([0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[KMGTPE]i|[numkMGTPE]|[eE][+-]?[0-9]+)?",
            value,
        )
        if not match or not match[1].strip("0."):
            raise ValueError("expected a positive Kubernetes storage quantity, e.g. 10Gi")
        return value


type Disk = Annotated[HostPathDisk | EphemeralDisk, Field(discriminator="type")]


# Keep the structure typed without duplicating the native Riffle configuration schema.
type ConfigValue = str | bool | int | FiniteFloat | list[ConfigValue] | dict[str, ConfigValue]
type NativeConfig = dict[str, ConfigValue]


class ComponentSpec(SpecModel):
    config: NativeConfig = Field(default_factory=dict)
    protected: ClassVar[frozenset[str]] = frozenset({"grpc_port", "http_port"})
    tables: ClassVar[frozenset[str]] = frozenset()

    @field_validator("config", mode="before")
    @classmethod
    def check_protected(cls, value: object) -> object:
        if not isinstance(value, dict):
            return value
        for table in cls.tables:
            if table in value and not isinstance(value[table], dict):
                raise ValueError(f"{table} must be a nested object")
        # Also reject a literal dotted key, which a TOML writer would otherwise quote.
        for path in cls.protected:
            table, _, child = path.partition(".")
            nested = value.get(table)
            if path in value or (child and isinstance(nested, dict) and child in nested):
                raise ValueError(f"{path} is protected by the operator")
        return value


class CoordinatorSpec(ComponentSpec):
    """The coordinator reserves only its service ports."""


class WorkerSpec(ComponentSpec):
    protected: ClassVar[frozenset[str]] = ComponentSpec.protected | {
        "urpc_port",
        "coordinator_quorum",
        "store_type",
        "memory_store.capacity",
        "localfile_store.data_paths",
        "localfile_store.launch_purge_enable",
        "fallback_random_ports_enable",
        "conf_reload_enable",
        "config_path",
    }
    tables: ClassVar[frozenset[str]] = frozenset(
        {"memory_store", "localfile_store", "runtime_config", "urpc_config"}
    )

    replicas: int = Field(ge=1, le=1000)
    memory_capacity: str = Field(
        default="128M", alias="memoryCapacity", pattern=r"^[1-9][0-9]{0,4}[MG]$"
    )
    storage: Literal["MEMORY", "MEMORY_LOCALFILE"] = "MEMORY_LOCALFILE"
    disks: list[Disk] | None = Field(default=None, min_length=1, max_length=32)

    @model_validator(mode="after")
    def check_disks(self) -> Self:
        if self.storage == "MEMORY" and "localfile_store" in self.config:
            raise ValueError("config.localfile_store requires MEMORY_LOCALFILE storage")
        if self.disks is not None:
            if self.storage != "MEMORY_LOCALFILE":
                raise ValueError("disks require MEMORY_LOCALFILE storage")
            paths = [disk.path for disk in self.disks if isinstance(disk, HostPathDisk)]
            if len(paths) != len(set(paths)):
                raise ValueError("hostPath directories must be unique")
        return self


class ClusterSpec(SpecModel):
    image: str = Field(min_length=1)
    coordinator: CoordinatorSpec = Field(default_factory=CoordinatorSpec)
    worker: WorkerSpec


class ReadyCondition(TypedDict):
    type: Literal["Ready"]
    status: Literal["True", "False"]
    reason: str
    message: str
    observedGeneration: int
    lastTransitionTime: str


class ClusterStatus(TypedDict):
    observedGeneration: int
    phase: Literal["Ready", "Pending", "Blocked"]
    coordinatorEndpoint: str
    replicas: int
    readyReplicas: int
    registeredReplicas: int
    conditions: list[ReadyCondition]
