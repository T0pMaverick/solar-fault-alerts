from datetime import datetime, timezone
from pydantic import BaseModel, Field


class AlarmEvent(BaseModel):
    source: str = "goodwe-sems"
    site_id: str
    inverter_id: str | None = None
    event_code: str
    fault_type: str = "fault"
    severity: str = "warning"
    status: str = "open"
    detected_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    cleared_at: datetime | None = None
    message: str
    fingerprint: str
    raw_payload: dict


class SolarSummary(BaseModel):
    site_id: str | None = None
    station_name: str | None = None
    captured_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    pv_power_w: float | None = None
    load_w: float | None = None
    grid_w: float | None = None
    battery_soc: float | None = None
    day_energy_kwh: float | None = None
    total_energy_kwh: float | None = None
    inverter_temp_c: float | None = None


class GenerationPoint(BaseModel):
    site_id: str
    collected_at: datetime
    power_w: float


class PacketLog(BaseModel):
    endpoint: str
    status_code: int
    latency_ms: int
    received_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    payload: dict | list | str | None = None


class PollResult(BaseModel):
    fetched_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    events: list[AlarmEvent] = Field(default_factory=list)
    summary: SolarSummary = Field(default_factory=SolarSummary)
    generation_points: list[GenerationPoint] = Field(default_factory=list)
    packets: list[PacketLog] = Field(default_factory=list)
    connectivity: dict = Field(default_factory=dict)
