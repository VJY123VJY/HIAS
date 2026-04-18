# HIAS Observability Service Integration Review Packet

## ENTRY POINT
The primary entry points are:
- **`app/emitter.py`**: The core `ObservabilityEmitter` which transmits signals without blocking or failing execution logic.
- **`app/hooks.py`**: The `@observe_stage` decorator acting as the boundary injection point across services.
- **`pravah_bridge.py`**: The proxy/sink that emulates the telemetry dashboard and bucket layer integration.

## CORE FLOW
The 3 files encompassing the main functionality are:
1. **`app/hooks.py`**: Intercepts requests, starts timers, triggers original execution without mutation, captures failures/latencies, and emits telemetry.
2. **`app/emitter.py`**: Prepares standard structured events (`AttendanceEvent`, `FailureEvent`, `SystemMetric`) and dispatches them asynchronously (fire-and-forget).
3. **`app/schemas.py`**: Strongly types the observability signals using Pydantic, enforcing JSON shapes while maintaining decoupling.

## LIVE FLOW
- Services (Ingestion, Recognition, Intelligence, Confidence, Storage) are adorned with `@observe_stage("StageName", emitter)`.
- When an execution starts, an `attendance_event` with `status: STARTED` is securely published.
- Logic is wrapped in a `try...except` block, ensuring no execution flow is mutated nor aborted natively by observability wrappers.
- Upon success, completion `attendance_event` and `system_metric` (latency in ms) are dispatched.
- A `predictable execution_id / trace_id` guarantees cross-stage continuity.
- Final events are gathered by the local edge collector bridge and aggregated for UX (Pravah Dashboard). 

## WHAT WAS BUILT
- **Schema Contracts**: Standard payload definitions ensuring event-consistency for downstream UX validation.
- **`ObservabilityEmitter`**: Zero side-effect architecture to offload payloads over HTTP cleanly.
- **Boundary Decorator `observe_stage`**: Auto-bind metrics, failures, and spans without polluting specific microservice logic.
- **Failure Resilience**: Complete system safety. If `prawah_bridge` goes down, the core generation workflows continue to resolve fully unhindered (adhering strictly to **Observe, Never Decide** metrics).

## FAILURE CASES
- **Connection Error from Target System / Dashboard Down**: Emitter gracefully swallows timeouts/errors. Core execution continues unaffected.
- **Service Execution Throws Exception**: Logically propagates original failure to execution wrapper. Emitter transmits `failure_event` immediately without breaking the throw block trace.
- **Out of Band Events (Invalid Payload schema)**: Validation errors inside emitter are ignored during production telemetry, preventing dashboard validation bugs from disrupting host services.

## PROOF

### [Sample JSON Payload] Attendance Event
```json
{
  "trace_id": "ab83ea28-af82-4161-bbf2-861fbd27efea",
  "timestamp": "2026-04-18T09:50:00.123456+00:00",
  "service_name": "backend_services",
  "event_type": "attendance_event",
  "stage": "Ingestion",
  "status": "STARTED",
  "metadata": {"args_count": 2, "kwargs_keys": []}
}
```

### [Sample JSON Payload] Failure Event
```json
{
  "trace_id": "ab83ea28-af82-4161-bbf2-861fbd27efea",
  "timestamp": "2026-04-18T09:51:10.201020+00:00",
  "service_name": "backend_services",
  "event_type": "failure_event",
  "error_code": "EXECUTION_ERROR",
  "error_message": "Simulated Recognition Failure (Noise detected)",
  "stack_trace": "Traceback (most recent call last)...",
  "recoverable": false,
  "context": {"stage": "Recognition"}
}
```

### [Sample JSON Payload] System Metric
```json
{
  "trace_id": "ab83ea28-af82-4161-bbf2-861fbd27efea",
  "timestamp": "2026-04-18T09:53:01.321000+00:00",
  "service_name": "backend_services",
  "event_type": "system_metric",
  "metric_name": "latency",
  "metric_value": 312.45,
  "unit": "ms",
  "labels": {"stage": "Intelligence"}
}
```

### [Integration Trace Logs Example]
```text
[Pravah Bridge] Received [attendance_event] -> Trace ID: f82d9f8... | Source: backend_services
[Pravah Bridge] Received [system_metric] -> Trace ID: f82d9f8... | Source: backend_services
[Pravah Bridge] Received [failure_event] -> Trace ID: f82d9f8... | Source: backend_services
```

### [Local Deployment Structure Documented]
- `Dockerfile` constructed specifically for pure Python API event sinks.
- `docker-compose.yml` operational payload configured with separated endpoints for dashboard aggregation.
