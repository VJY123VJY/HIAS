import os
import statistics
from datetime import datetime, timezone
from typing import Any, Dict, List

import uvicorn
from fastapi import FastAPI, HTTPException, Query, Request

from app.storage import (
    EVENT_LOG_FILE,
    STORAGE_LOG_FILE,
    append_jsonl,
    ensure_log_dir,
    load_event_log,
    load_storage_records,
    utc_now,
    validate_hash_chain,
)


START_TIME = datetime.now(timezone.utc)
app = FastAPI(title="HIAS Visibility API", version="1.0.0")


def parse_timestamp(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def tail(rows: List[Dict[str, Any]], limit: int) -> List[Dict[str, Any]]:
    if limit <= 0:
        return []
    return rows[-limit:]


def format_bridge_log(payload: Dict[str, Any]) -> str:
    event_type = payload.get("event_type", "unknown_event")
    stage = payload.get("stage") or payload.get("context", {}).get("stage") or "-"
    status = payload.get("status") or payload.get("metric_name") or payload.get("error_code") or "-"
    trace_id = payload.get("trace_id", "unknown-trace")
    service_name = payload.get("service_name", "unknown-service")
    return (
        f"[Pravah Bridge] event={event_type} trace_id={trace_id} "
        f"stage={stage} status={status} source={service_name}"
    )


def build_live_events(limit: int) -> List[Dict[str, Any]]:
    observability_events = [
        {
            "timestamp": event["timestamp"],
            "trace_id": event["trace_id"],
            "event_type": event["event_type"],
            "status": event.get("status") or event.get("metric_name") or "FAILED",
            "stage": event.get("stage") or event.get("context", {}).get("stage") or "system",
            "source": "observability",
        }
        for event in load_event_log()
    ]
    storage_events = [
        {
            "timestamp": record["timestamp"],
            "trace_id": record["trace_id"],
            "event_type": "storage_record",
            "status": record["status"],
            "stage": "Storage",
            "route": record["route"],
            "source": "storage",
        }
        for record in load_storage_records()
    ]
    combined = observability_events + storage_events
    combined.sort(key=lambda item: parse_timestamp(item["timestamp"]))
    return list(reversed(tail(combined, limit)))


def build_system_status() -> Dict[str, Any]:
    events = load_event_log()
    storage_summary = validate_hash_chain(load_storage_records())
    now = datetime.now(timezone.utc)

    latency_values = [
        float(event["metric_value"])
        for event in events
        if event.get("event_type") == "system_metric" and event.get("metric_name") == "latency"
    ]
    failure_events = [event for event in events if event.get("event_type") == "failure_event"]

    last_event_at = events[-1]["timestamp"] if events else None
    pipeline_recent = False
    if last_event_at:
        pipeline_recent = (now - parse_timestamp(last_event_at)).total_seconds() <= 180

    route_counts = {"AUTO": 0, "REVIEW": 0, "REJECT": 0}
    for record in storage_summary["records"]:
        route = record.get("route")
        if route in route_counts:
            route_counts[route] += 1

    avg_latency = round(statistics.fmean(latency_values), 2) if latency_values else 0.0
    max_latency = round(max(latency_values), 2) if latency_values else 0.0
    p95_latency = 0.0
    if latency_values:
        ordered = sorted(latency_values)
        index = max(0, min(len(ordered) - 1, int(len(ordered) * 0.95) - 1))
        p95_latency = round(ordered[index], 2)

    service_health = {
        "pravah_bridge": "healthy",
        "pipeline": "healthy" if pipeline_recent else "idle",
        "storage": "healthy" if storage_summary["hash_chain_valid"] else "degraded",
    }
    overall_status = "healthy"
    if "degraded" in service_health.values():
        overall_status = "degraded"

    return {
        "status": overall_status,
        "generated_at": utc_now(),
        "service_health": service_health,
        "latency": {
            "avg_ms": avg_latency,
            "max_ms": max_latency,
            "p95_ms": p95_latency,
            "sample_count": len(latency_values),
        },
        "failure_count": len(failure_events),
        "routing": route_counts,
        "last_event_at": last_event_at,
        "uptime_seconds": round((now - START_TIME).total_seconds(), 2),
        "log_files": {
            "observability": str(EVENT_LOG_FILE),
            "storage": str(STORAGE_LOG_FILE),
        },
    }


@app.get("/health")
async def health_check() -> Dict[str, Any]:
    return {
        "status": "healthy",
        "generated_at": utc_now(),
        "event_log_exists": EVENT_LOG_FILE.exists(),
        "storage_log_exists": STORAGE_LOG_FILE.exists(),
    }


@app.post("/events")
async def receive_event(request: Request) -> Dict[str, Any]:
    payload = await request.json()
    append_jsonl(EVENT_LOG_FILE, payload)
    print(format_bridge_log(payload), flush=True)
    return {"status": "received"}


@app.get("/fetch-all-events")
async def fetch_all_events(limit: int = Query(default=100, ge=1, le=500)) -> Dict[str, Any]:
    summary = validate_hash_chain(load_storage_records())
    records = tail(summary["records"], limit)
    return {
        "count": len(records),
        "hash_chain_valid": summary["hash_chain_valid"],
        "invalid_record_count": summary["invalid_record_count"],
        "records": records,
    }


@app.get("/fetch-by-trace")
async def fetch_by_trace(trace_id: str) -> Dict[str, Any]:
    storage_summary = validate_hash_chain(load_storage_records())
    storage_records = [record for record in storage_summary["records"] if record["trace_id"] == trace_id]
    event_records = [event for event in load_event_log() if event.get("trace_id") == trace_id]

    if not storage_records and not event_records:
        raise HTTPException(status_code=404, detail=f"Trace '{trace_id}' not found")

    return {
        "trace_id": trace_id,
        "hash_chain_valid": all(record["hash_valid"] for record in storage_records) if storage_records else True,
        "storage_records": storage_records,
        "event_records": event_records,
    }


@app.get("/system-status")
async def system_status() -> Dict[str, Any]:
    return build_system_status()


@app.get("/events/live")
async def events_live(limit: int = Query(default=20, ge=1, le=50)) -> Dict[str, Any]:
    live_events = build_live_events(limit)
    return {
        "count": len(live_events),
        "events": live_events,
    }


@app.get("/review-queue")
async def review_queue(limit: int = Query(default=50, ge=1, le=100)) -> Dict[str, Any]:
    review_records = [
        record
        for record in validate_hash_chain(load_storage_records())["records"]
        if record.get("route") == "REVIEW"
    ]
    review_records.sort(key=lambda item: parse_timestamp(item["timestamp"]), reverse=True)
    review_records = review_records[:limit]
    return {
        "count": len(review_records),
        "queue": review_records,
    }


if __name__ == "__main__":
    ensure_log_dir()
    uvicorn.run(app, host="0.0.0.0", port=int(os.environ.get("PORT", "8080")))
