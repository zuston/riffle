"""Validate the RiffleCluster fields used by the controller before writing child resources."""

import re
from typing import Annotated, Literal, NotRequired, Self, TypedDict

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator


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


type NodeName = Annotated[
    str,
    Field(
        max_length=253,
        pattern=r"^[a-z0-9]([-a-z0-9]*[a-z0-9])?([.][a-z0-9]([-a-z0-9]*[a-z0-9])?)*$",
    ),
]


class WorkerSpec(SpecModel):
    replicas: int = Field(ge=1, le=1000)
    excluded_nodes: list[NodeName] = Field(
        default_factory=list, alias="excludedNodes", max_length=256
    )
    memory_capacity: str = Field(
        default="128M", alias="memoryCapacity", pattern=r"^[1-9][0-9]{0,4}[MG]$"
    )
    storage: Literal["MEMORY", "MEMORY_LOCALFILE"] = "MEMORY_LOCALFILE"
    disks: list[Disk] | None = Field(default=None, min_length=1, max_length=32)

    @field_validator("excluded_nodes")
    @classmethod
    def unique_nodes(cls, nodes: list[str]) -> list[str]:
        if len(nodes) != len(set(nodes)):
            raise ValueError("excludedNodes must be unique")
        return nodes

    @model_validator(mode="after")
    def check_disks(self) -> Self:
        if self.disks is not None:
            if self.storage != "MEMORY_LOCALFILE":
                raise ValueError("disks require MEMORY_LOCALFILE storage")
            paths = [disk.path for disk in self.disks if isinstance(disk, HostPathDisk)]
            if len(paths) != len(set(paths)):
                raise ValueError("hostPath directories must be unique")
        return self


class ClusterSpec(SpecModel):
    image: str = Field(min_length=1)
    worker: WorkerSpec


class ReadyCondition(TypedDict):
    type: Literal["Ready"]
    status: Literal["True", "False"]
    reason: str
    message: str
    observedGeneration: int
    lastTransitionTime: str


class Drain(TypedDict):
    action: Literal["ScaleDown", "Relocate"]
    pod: str
    uid: str
    activeApplications: NotRequired[int]


class ClusterStatus(TypedDict):
    drain: NotRequired[Drain]
    replicas: int
    availableReplicas: int
    observedGeneration: int
    phase: Literal["Ready", "Pending", "Blocked"]
    coordinatorEndpoint: str
    readyReplicas: int
    registeredReplicas: int
    conditions: list[ReadyCondition]
