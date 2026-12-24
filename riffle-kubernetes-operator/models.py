"""Validate the RiffleCluster fields used by the controller before writing child resources."""

import re
from decimal import Decimal, InvalidOperation
from typing import Annotated, ClassVar, Literal, NotRequired, Self, TypedDict

from pydantic import (
    AfterValidator,
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    FiniteFloat,
    field_validator,
    model_validator,
)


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


QUANTITY = re.compile(r"\+?([0-9]+(?:\.[0-9]*)?|\.[0-9]+)([KMGTPE]i|[numkMGTPE]|[eE][+-]?[0-9]+)?")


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
        match = QUANTITY.fullmatch(value)
        if not match or not match[1].strip("0."):
            raise ValueError("expected a positive Kubernetes storage quantity, e.g. 10Gi")
        return value


type Disk = Annotated[HostPathDisk | EphemeralDisk, Field(discriminator="type")]


# Keep the structure typed without duplicating the native Riffle configuration schema.
type ConfigValue = str | bool | int | FiniteFloat | list[ConfigValue] | dict[str, ConfigValue]
type NativeConfig = dict[str, ConfigValue]


def quantity_string(value: object) -> object:
    # The CRD accepts both integer cores/bytes and strings. Keep booleans invalid.
    return str(value) if type(value) is int else value


type ResourceMap = dict[
    Literal["cpu", "memory"],
    Annotated[str, Field(max_length=64), BeforeValidator(quantity_string)],
]


# Lightkube rounds to 0.001 and does not recognize all Kubernetes quantity suffixes.
QUANTITY_UNITS = {
    **{
        unit: Decimal(1000) ** i
        for i, unit in enumerate(("n", "u", "m", "", "k", "M", "G", "T", "P", "E"), -3)
    },
    **{f"{unit}i": Decimal(1024) ** i for i, unit in enumerate("KMGTPE", 1)},
}


def quantity_value(value: str) -> Decimal:
    """Compare quantities in cores or bytes without changing the input sent to Kubernetes."""
    match = QUANTITY.fullmatch(value)
    if not match:
        raise ValueError("expected a positive Kubernetes quantity")
    number, suffix = match.groups("")
    if suffix in QUANTITY_UNITS:
        return Decimal(number) * QUANTITY_UNITS[suffix]
    # The remaining suffix form is a decimal exponent, e.g. 1e9.
    try:
        return Decimal(value)
    except InvalidOperation as exc:
        raise ValueError("invalid Kubernetes quantity exponent") from exc


class ComputeResources(SpecModel):
    requests: ResourceMap = Field(default_factory=dict)
    limits: ResourceMap = Field(default_factory=dict)

    @model_validator(mode="after")
    def check_quantities(self) -> Self:
        for section, amounts in (("requests", self.requests), ("limits", self.limits)):
            for key, value in amounts.items():
                minimum = Decimal("0.001") if key == "cpu" else Decimal(1)
                if quantity_value(value) < minimum:
                    raise ValueError(f"{section}.{key} must be at least {minimum}")
        for key, request in self.requests.items():
            limit = self.limits.get(key)
            if limit is not None and quantity_value(request) > quantity_value(limit):
                raise ValueError(f"requests.{key} must not exceed limits.{key}")
        return self


LABEL_NAME = re.compile(r"[A-Za-z0-9](?:[-A-Za-z0-9_.]{0,61}[A-Za-z0-9])?")
DNS_LABEL = re.compile(r"[a-z0-9](?:[-a-z0-9]*[a-z0-9])?")


def label_key(key: str) -> str:
    prefix, separator, name = key.rpartition("/")
    if not LABEL_NAME.fullmatch(name) or (
        separator
        and (len(prefix) > 253 or not all(DNS_LABEL.fullmatch(p) for p in prefix.split(".")))
    ):
        raise ValueError("expected a Kubernetes label key")
    return key


type LabelKey = Annotated[str, AfterValidator(label_key)]
type LabelValue = Annotated[str, Field(pattern=rf"^({LABEL_NAME.pattern})?$")]


class TolerationSpec(SpecModel):
    key: LabelKey | Literal[""] = ""
    operator: Literal["Equal", "Exists"] = "Equal"
    value: LabelValue = ""
    effect: Literal["NoSchedule", "PreferNoSchedule", "NoExecute", ""] = ""
    toleration_seconds: int | None = Field(
        default=None, alias="tolerationSeconds", ge=0, le=2**63 - 1
    )

    @model_validator(mode="after")
    def check_toleration(self) -> Self:
        if not self.key and self.operator != "Exists":
            raise ValueError("an empty key requires operator Exists")
        if self.operator == "Exists" and self.value:
            raise ValueError("operator Exists requires an empty value")
        if self.toleration_seconds is not None and self.effect != "NoExecute":
            raise ValueError("tolerationSeconds requires effect NoExecute")
        return self


class SpreadConstraint(SpecModel):
    topology_key: LabelKey = Field(alias="topologyKey")
    max_skew: int = Field(default=1, alias="maxSkew", ge=1, le=2**31 - 1)
    when_unsatisfiable: Literal["DoNotSchedule", "ScheduleAnyway"] = Field(
        default="ScheduleAnyway", alias="whenUnsatisfiable"
    )
    min_domains: int | None = Field(default=None, alias="minDomains", ge=1, le=2**31 - 1)

    @model_validator(mode="after")
    def check_domains(self) -> Self:
        if self.min_domains is not None and self.when_unsatisfiable != "DoNotSchedule":
            raise ValueError("minDomains requires DoNotSchedule")
        return self


class ComponentSpec(SpecModel):
    image: str = Field(pattern=r"^\S+$")
    node_selector: dict[LabelKey, LabelValue] = Field(default_factory=dict, alias="nodeSelector")
    tolerations: list[TolerationSpec] = Field(default_factory=list, max_length=64)
    pod_anti_affinity: Literal["disabled", "preferred", "required"] = Field(
        default="disabled", alias="podAntiAffinity"
    )
    topology_spread_constraints: list[SpreadConstraint] = Field(
        default_factory=list, alias="topologySpreadConstraints", max_length=64
    )
    resources: ComputeResources = Field(default_factory=ComputeResources)
    config: NativeConfig = Field(default_factory=dict)
    protected: ClassVar[frozenset[str]] = frozenset({"grpc_port", "http_port"})
    tables: ClassVar[frozenset[str]] = frozenset()

    @field_validator("topology_spread_constraints")
    @classmethod
    def unique_spreads(cls, constraints: list[SpreadConstraint]) -> list[SpreadConstraint]:
        if len({(c.topology_key, c.when_unsatisfiable) for c in constraints}) != len(constraints):
            raise ValueError("topologyKey and whenUnsatisfiable pairs must be unique")
        return constraints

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
    replicas: int = Field(default=2, ge=1, le=2)
    pod_anti_affinity: Literal["disabled", "preferred", "required"] = Field(
        default="required", alias="podAntiAffinity"
    )

    @model_validator(mode="after")
    def check_placement(self) -> Self:
        if self.replicas > 1 and self.pod_anti_affinity != "required":
            raise ValueError("Two coordinators require podAntiAffinity: required")
        return self


type Duration = Annotated[str, Field(pattern=r"^[1-9][0-9]{0,7}(ms|s|min|h|d)$")]


class DecommissionSettings(SpecModel):
    decommission_timeout: Duration = Field(default="1d", alias="decommissionTimeout")
    stable_period: Duration = Field(default="1min", alias="decommissionStablePeriod")


class UpgradeSettings(DecommissionSettings):
    strategy: Literal["BlueGreen"] = "BlueGreen"
    startup_timeout: Duration = Field(default="30min", alias="startupTimeout")
    rollback_window: Duration | Literal["0s"] = Field(default="0s", alias="rollbackWindow")


class WorkerSpec(ComponentSpec):
    scale_down: DecommissionSettings = Field(
        default_factory=DecommissionSettings, alias="scaleDown"
    )
    upgrade: UpgradeSettings = Field(default_factory=UpgradeSettings)
    revision_history_limit: int = Field(default=10, alias="revisionHistoryLimit", ge=1, le=100)
    protected: ClassVar[frozenset[str]] = ComponentSpec.protected | {
        "initial_unhealthy_status_enable",
        "decommission_auto_shutdown_enable",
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
        {"memory_store", "localfile_store", "runtime_config", "urpc_config", "metrics"}
    )

    replicas: int = Field(ge=1, le=1000)
    memory_capacity: str | None = Field(
        default=None, alias="memoryCapacity", pattern=r"^[1-9][0-9]{0,4}[MG]$"
    )
    memory_capacity_ratio: FiniteFloat | None = Field(
        default=None, alias="memoryCapacityRatio", gt=0, lt=1
    )
    storage: Literal["MEMORY", "MEMORY_LOCALFILE"] = "MEMORY_LOCALFILE"
    disks: list[Disk] | None = Field(default=None, min_length=1, max_length=32)

    @property
    def default_memory_request(self) -> str:
        if self.memory_capacity is None:
            return "256Mi"
        # Keep the original Pod sizing for existing fixed-capacity clusters.
        capacity = self.memory_capacity
        pool_mib = int(capacity[:-1]) * (1024 if capacity.endswith("G") else 1)
        return f"{pool_mib + 128}Mi"

    @property
    def store_capacity(self) -> str:
        """Riffle accepts a string of exact bytes as well as legacy M/G settings."""
        if self.memory_capacity is not None:
            return self.memory_capacity
        budget = (
            self.resources.limits.get("memory")
            or self.resources.requests.get("memory")
            or self.default_memory_request
        )
        total = quantity_value(budget)
        if total > 2**63 - 1:
            raise ValueError("Worker memory exceeds the signed 64-bit byte range")
        ratio = (
            Decimal(str(self.memory_capacity_ratio))
            if self.memory_capacity_ratio is not None
            else Decimal("0.7")
        )
        return str(int(total * ratio))

    @model_validator(mode="after")
    def check_memory(self) -> Self:
        if self.memory_capacity is not None and self.memory_capacity_ratio is not None:
            raise ValueError("memoryCapacity and memoryCapacityRatio are mutually exclusive")
        capacity = quantity_value(self.store_capacity)
        if capacity < 1:
            raise ValueError("memoryCapacityRatio must allocate at least one byte")
        for section, amounts in (
            ("requests", self.resources.requests),
            ("limits", self.resources.limits),
        ):
            memory = amounts.get("memory")
            if memory is not None and quantity_value(memory) <= capacity:
                raise ValueError(
                    f"resources.{section}.memory must exceed memoryCapacity ({self.store_capacity})"
                )
        return self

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


class PodMonitorSpec(SpecModel):
    enabled: bool = False
    interval: str = Field(default="20s", pattern=r"^[1-9][0-9]{0,3}(ms|s|m|h|d)$")
    labels: dict[LabelKey, LabelValue] = Field(default_factory=dict)


class MonitoringSpec(SpecModel):
    pod_monitor: PodMonitorSpec = Field(default_factory=PodMonitorSpec, alias="podMonitor")


class ClusterSpec(SpecModel):
    coordinator: CoordinatorSpec
    worker: WorkerSpec
    monitoring: MonitoringSpec = Field(default_factory=MonitoringSpec)


class ClusterCondition(TypedDict):
    type: Literal["Ready", "PodMonitorReady"]
    status: Literal["True", "False"]
    reason: str
    message: str
    observedGeneration: int
    lastTransitionTime: str


class ClusterDisplay(TypedDict):
    coordinators: str
    workers: str
    registered: str


class WorkerVersions(TypedDict):
    currentRevision: int
    lastAllocatedRevision: int
    targetRevision: NotRequired[int]
    targetHash: NotRequired[str]


class ClusterStatus(TypedDict):
    observedGeneration: int
    phase: Literal["Ready", "Degraded", "Pending", "Blocked", "Upgrading", "ScalingDown"]
    scaleDown: NotRequired[dict[str, object]]
    upgrade: NotRequired[dict[str, object]]
    worker: NotRequired[WorkerVersions]
    coordinatorEndpoint: str
    coordinatorEndpoints: list[str]
    availableCoordinators: int
    replicas: int
    readyReplicas: int
    registeredReplicas: int
    display: ClusterDisplay
    conditions: list[ClusterCondition]
