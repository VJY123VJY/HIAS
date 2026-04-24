import os
import sys
import time
import uuid
from typing import Dict, List


current_dir = os.path.dirname(os.path.abspath(__file__))
parent_dir = os.path.dirname(current_dir)
if parent_dir not in sys.path:
    sys.path.insert(0, parent_dir)

from app.services import (  # noqa: E402
    apply_intelligence,
    calculate_confidence,
    derive_trace_seed,
    ingest_data,
    recognize_pattern,
    store_result,
)


def run_pipeline() -> Dict[str, object]:
    trace_id = str(uuid.uuid4())
    print("\n" + "=" * 50)
    print(f"Starting new trace execution: {trace_id}")
    print("=" * 50)

    try:
        data = ingest_data(
            trace_id,
            {"raw_data": "sample_video_buffer", "payload_type": "attendance_event"},
        )
    except Exception as exc:
        print(f"[{trace_id}] Pipeline stopped during Ingestion: {exc}")
        return {"trace_id": trace_id, "outcome": "FAILED", "stage": "Ingestion"}

    try:
        pattern = recognize_pattern(trace_id, data)
    except Exception as exc:
        print(f"[{trace_id}] Recognition failed ({exc}). Implementing graceful fallback...")
        pattern = {
            "pattern": "fallback_noise_filtered",
            "source": "fallback",
            "trace_seed": derive_trace_seed(trace_id),
        }

    try:
        intel = apply_intelligence(trace_id, pattern)
    except Exception as exc:
        print(f"[{trace_id}] Pipeline stopped during Intelligence: {exc}")
        return {"trace_id": trace_id, "outcome": "FAILED", "stage": "Intelligence"}

    try:
        confidence = calculate_confidence(trace_id, intel)
    except Exception as exc:
        print(f"[{trace_id}] Pipeline stopped during Confidence: {exc}")
        return {"trace_id": trace_id, "outcome": "FAILED", "stage": "Confidence"}

    try:
        storage_result = store_result(trace_id, confidence)
    except Exception as exc:
        print(f"[{trace_id}] Pipeline stopped during Storage: {exc}")
        return {"trace_id": trace_id, "outcome": "FAILED", "stage": "Storage"}

    print(
        f"[{trace_id}] Pipeline Execution Completed Successfully -> "
        f"{storage_result['route']} / {storage_result['storage_status']}"
    )
    return {"trace_id": trace_id, "outcome": "COMPLETED", **storage_result}


def run_batch(iterations: int, interval_seconds: float) -> List[Dict[str, object]]:
    results: List[Dict[str, object]] = []
    for index in range(iterations):
        results.append(run_pipeline())
        if index < iterations - 1:
            time.sleep(interval_seconds)
    return results


if __name__ == "__main__":
    run_count = int(os.environ.get("RUN_COUNT", "0"))
    run_interval_seconds = float(os.environ.get("RUN_INTERVAL_SECONDS", "2"))

    print("Starting Continuous Observability Simulator...")
    try:
        if run_count > 0:
            run_batch(run_count, run_interval_seconds)
        else:
            while True:
                run_pipeline()
                time.sleep(run_interval_seconds)
    except KeyboardInterrupt:
        print("\nSimulator stopped by user.")
    finally:
        print("\nWaiting 2 seconds to allow background emitter threads to flush...")
        time.sleep(2)
