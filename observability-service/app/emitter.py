import json
import logging
import threading
import requests
import time
from traceback import format_exc
from pydantic import ValidationError
from .schemas import AttendanceEvent, FailureEvent, SystemMetric

# Configurable endpoint for the local Pravah Bridge
import os
PRAVAH_BRIDGE_URL = os.environ.get("PRAVAH_BRIDGE_URL", "http://localhost:8080/events")

class ObservabilityEmitter:
    def __init__(self, service_name: str, bridge_url: str = PRAVAH_BRIDGE_URL):
        self.service_name = service_name
        self.bridge_url = bridge_url
        self._lock = threading.Lock()

    def _fire_and_forget(self, payload: dict):
        def _send():
            try:
                requests.post(self.bridge_url, json=payload, timeout=2.0)
            except Exception:
                # Strictly observe, never decide. If observability fails, do not crash execution logic.
                pass
        
        thread = threading.Thread(target=_send, daemon=True)
        thread.start()

    def emit_attendance(self, trace_id: str, stage: str, status: str, metadata: dict = None):
        try:
            event = AttendanceEvent(
                trace_id=trace_id,
                service_name=self.service_name,
                stage=stage,
                status=status,
                metadata=metadata or {}
            )
            self._fire_and_forget(event.dict())
        except ValidationError:
            # Swallow validation errors to not break host app
            pass

    def emit_failure(self, trace_id: str, error_code: str, error_message: str, recoverable: bool = False, context: dict = None, exc_info: bool = False):
        stack = format_exc() if exc_info else None
        try:
            event = FailureEvent(
                trace_id=trace_id,
                service_name=self.service_name,
                error_code=error_code,
                error_message=error_message,
                stack_trace=stack,
                recoverable=recoverable,
                context=context or {}
            )
            self._fire_and_forget(event.dict())
        except ValidationError:
            pass

    def emit_metric(self, trace_id: str, metric_name: str, metric_value: float, unit: str, labels: dict = None):
        try:
            event = SystemMetric(
                trace_id=trace_id,
                service_name=self.service_name,
                metric_name=metric_name,
                metric_value=metric_value,
                unit=unit,
                labels=labels or {}
            )
            self._fire_and_forget(event.dict())
        except ValidationError:
            pass
