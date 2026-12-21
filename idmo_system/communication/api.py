from typing import ClassVar
from enum import StrEnum

from pydantic import BaseModel, ConfigDict, Field, model_validator


class BaseMessage(BaseModel):
    kafka_topic: ClassVar[str] = None
    message_type: str
    source_module: str
    target_module: str

    @classmethod
    def get_topic(cls) -> str:
        return cls.kafka_topic


class DomainType(StrEnum):
    RAN = 'ran'
    CORE = 'core'


class UnityCoreCapabilities(BaseModel):
    model_config = ConfigDict(extra="forbid")

    cpu: int
    memory_gb: float
    storage_gb: float
    maxNumberofUEs: int


class UnityRanCapabilities(BaseModel):
    model_config = ConfigDict(extra="forbid")

    maxNumberofUEs: int
    nROperatingBands: list[str] # e.g. ['n78', 'n258']
    coverageAreaTAList: list[tuple[int, int, int]] # TAI - Tracking Area Identity (mcc, mnc, tac) 
    positioning: bool
    core_links: dict[str, float] = {} # CORE domain name -> link latency [ms]


class RanRFS(BaseModel):
    """Resource Facing Service requested from a RAN domain. Missing values (None) are not constrained.
    The bounds reject implausible values (e.g. from the LLM); whether a domain can serve them is decided by feasibility."""
    model_config = ConfigDict(extra="forbid")

    bandwidth_mhz: float | None = Field(default=None, gt=0, le=10_000)
    latency_ms: float | None = Field(default=None, gt=0, le=10_000)
    throughput_mbps: float | None = Field(default=None, gt=0, le=1_000_000)
    num_ues: int | None = Field(default=None, ge=1, le=10_000_000)
    tac: int | None = Field(default=None, ge=0, le=0xFFFFFF) # Tracking Area Code (24 bits in 5G)
    duration_s: float | None = Field(default=None, gt=0, le=30 * 24 * 3600)


class CoreRFS(BaseModel):
    """Resource Facing Service requested from a CORE domain."""
    model_config = ConfigDict(extra="forbid")

    priority: int | None = Field(default=None, ge=1, le=10) # 1 = highest
    latency_ms: float | None = Field(default=None, gt=0, le=10_000) # Max RAN <-> CORE link latency


class ResourceFacingService(BaseModel):
    model_config = ConfigDict(extra="forbid")

    ran: RanRFS = RanRFS()
    core: CoreRFS = CoreRFS()

    @model_validator(mode="after")
    def _not_empty(self):
        if all(v is None for v in (*self.ran.model_dump().values(), *self.core.model_dump().values())):
            raise ValueError("the request does not specify any requirement")
        return self


class DomainRegistrationRequest(BaseMessage):
    kafka_topic = 'unity6g.domain.registration.request'
    message_type: str = 'DomainRegistrationRequest'
    domain_name: str
    domain_type: DomainType
    capabilities: UnityCoreCapabilities | UnityRanCapabilities


class DomainRegistrationResponse(BaseMessage):
    kafka_topic = 'unity6g.domain.registration.response'
    message_type: str = 'DomainRegistrationResponse'
    status: bool
    message: str | None = None

    domain_unique_id: str | None = None
    topic_domain_to_idmo: str | None = None
    topic_idmo_to_domain: str | None = None
    heartbeat_interval_s: float | None = None
    

class DomainHealthMessage(BaseMessage):
    message_type: str = 'DomainHealthMessage'
    status: bool
    message: str | None = None

