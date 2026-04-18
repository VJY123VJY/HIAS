from pydantic import BaseModel, Field, root_validator
from typing import Dict, Any, Optional, Literal
from datetime import datetime, timezone

def get_utc_now():
    return datetime.now(timezone.utc).isoformat()

class BaseSignal(BaseModel):
    trace_id: str = Field(..., description="Unique identifier for the trace")
    timestamp: str = Field(default_factory=get_utc_now)
    service_name: str = Field(..., description="Name of the service emitting the signal")

class AttendanceEvent(BaseSignal):
    event_type: Literal["attendance_event"] = "attendance_event"
    stage: str = Field(..., description="Ingestion, Recognition, Intelligence, Confidence, or Storage")
    status: str = Field(..., description="STARTED, COMPLETED, or FAILED")
    metadata: Optional[Dict[str, Any]] = Field(default_factory=dict)

class FailureEvent(BaseSignal):
    event_type: Literal["failure_event"] = "failure_event"
    error_code: str
    error_message: str
    stack_trace: Optional[str] = None
    recoverable: bool = False
    context: Optional[Dict[str, Any]] = Field(default_factory=dict)

class SystemMetric(BaseSignal):
    event_type: Literal["system_metric"] = "system_metric"
    metric_name: str = Field(..., description="latency, throughput, failure_count, uptime")
    metric_value: float
    unit: str
    labels: Optional[Dict[str, str]] = Field(default_factory=dict)
