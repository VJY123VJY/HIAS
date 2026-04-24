import random
import time
from typing import Dict

from .emitter import ObservabilityEmitter
from .hooks import observe_stage
from .storage import append_storage_record


emitter = ObservabilityEmitter(service_name="backend_services")


def derive_trace_seed(trace_id: str) -> int:
    return sum(ord(char) for char in trace_id if char != "-") % 100


def classify_route(confidence_score: float) -> str:
    if confidence_score >= 85:
        return "AUTO"
    if confidence_score >= 55:
        return "REVIEW"
    return "REJECT"


@observe_stage("Ingestion", emitter)
def ingest_data(trace_id: str, payload: Dict[str, str]) -> Dict[str, object]:
    print(f"[Ingestion] Processing trace: {trace_id}")
    time.sleep(random.uniform(0.1, 0.3))
    return {
        "status": "ingested",
        "size": len(payload),
        "payload_type": payload.get("payload_type", "attendance_event"),
    }


@observe_stage("Recognition", emitter)
def recognize_pattern(trace_id: str, data: Dict[str, object]) -> Dict[str, object]:
    print(f"[Recognition] Processing trace: {trace_id}")
    time.sleep(random.uniform(0.2, 0.5))

    if not data or "status" not in data:
        raise ValueError("Invalid input data passed to Recognition")

    trace_seed = derive_trace_seed(trace_id)
    if trace_seed % 11 == 0:
        raise ValueError("Simulated Recognition Failure (Noise detected despite preprocessing)")

    return {
        "pattern": "detected",
        "source": "recognition",
        "trace_seed": trace_seed,
    }


@observe_stage("Intelligence", emitter)
def apply_intelligence(trace_id: str, state: Dict[str, object]) -> Dict[str, object]:
    print(f"[Intelligence] Processing trace: {trace_id}")
    time.sleep(random.uniform(0.3, 0.6))
    return {
        "intelligence_score": 0.95,
        "pattern": state["pattern"],
        "source": state.get("source", "recognition"),
        "trace_seed": state.get("trace_seed", derive_trace_seed(trace_id)),
    }


@observe_stage("Confidence", emitter)
def calculate_confidence(trace_id: str, intel_state: Dict[str, object]) -> Dict[str, object]:
    print(f"[Confidence] Processing trace: {trace_id}")
    time.sleep(random.uniform(0.1, 0.2))

    trace_seed = int(intel_state.get("trace_seed", derive_trace_seed(trace_id)))
    base_score = 35 + (trace_seed % 61)
    if intel_state.get("source") != "recognition":
        base_score -= 20

    confidence_score = float(max(5, min(99, base_score)))
    routing_decision = classify_route(confidence_score)

    print(f"[Confidence] Trace {trace_id} scored {confidence_score:.2f} -> {routing_decision}")
    return {
        "confidence_score": confidence_score,
        "routing_decision": routing_decision,
        "pattern": intel_state.get("pattern"),
        "source": intel_state.get("source"),
        "trace_seed": trace_seed,
    }


@observe_stage("Storage", emitter)
def store_result(trace_id: str, final_state: Dict[str, object]) -> Dict[str, object]:
    print(f"[Storage] Processing trace: {trace_id}")
    max_retries = 3
    route = str(final_state["routing_decision"])
    confidence_score = float(final_state["confidence_score"])

    outcome_map = {
        "AUTO": ("STORED", False, ""),
        "REVIEW": ("REVIEW_QUEUE", False, "confidence_review"),
        "REJECT": ("FLAGGED", True, ""),
    }
    storage_status, flagged, queue_name = outcome_map[route]

    for attempt in range(max_retries):
        time.sleep(random.uniform(0.1, 0.4))
        if random.random() < 0.1:
            print(
                f"[{trace_id}] [Storage] Connection lost to Bucket Layer on attempt {attempt + 1}. Retrying..."
            )
            if attempt == max_retries - 1:
                raise IOError("Connection lost to Bucket Layer after max retries")
            time.sleep(0.5)
            continue

        record = append_storage_record(
            trace_id=trace_id,
            route=route,
            status=storage_status,
            confidence_score=confidence_score,
            flagged=flagged,
            queue_name=queue_name,
            data={
                "pattern": final_state.get("pattern"),
                "source": final_state.get("source"),
                "trace_seed": final_state.get("trace_seed"),
            },
        )
        print(
            f"[Routing] Trace {trace_id} -> {route} | outcome={storage_status} | hash={record['hash'][:12]}..."
        )
        return {
            "trace_id": trace_id,
            "route": route,
            "storage_status": storage_status,
            "stored": route == "AUTO",
            "queued_for_review": route == "REVIEW",
            "flagged": route == "REJECT",
            "record_hash": record["hash"],
        }

    raise IOError("Storage retries exhausted without a final outcome")
