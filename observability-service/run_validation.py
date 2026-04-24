import os
import subprocess
import sys
import time
from collections import Counter, defaultdict, deque
from pathlib import Path
from threading import Thread
from typing import Deque, List

import requests

from app.main import run_batch
from app.storage import load_event_log, reset_logs


ROOT = Path(__file__).resolve().parent
BRIDGE_URL = os.environ.get("VALIDATION_BRIDGE_URL", "http://127.0.0.1:8080")
RUN_COUNT = int(os.environ.get("VALIDATION_RUN_COUNT", "25"))
RUN_INTERVAL_SECONDS = float(os.environ.get("VALIDATION_RUN_INTERVAL_SECONDS", "0.05"))


def read_stream(stream, buffer: Deque[str]) -> None:
    for line in iter(stream.readline, ""):
        buffer.append(line.rstrip())


def wait_for_bridge(timeout_seconds: int = 20) -> None:
    deadline = time.time() + timeout_seconds
    last_error = None
    while time.time() < deadline:
        try:
            response = requests.get(f"{BRIDGE_URL}/health", timeout=2)
            response.raise_for_status()
            return
        except Exception as exc:  # pragma: no cover - operational wait loop
            last_error = exc
            time.sleep(0.5)
    raise RuntimeError(f"Bridge did not become healthy in time: {last_error}")


def validate_trace_continuity(events: List[dict]) -> bool:
    trace_stages = defaultdict(set)
    for event in events:
        if event.get("event_type") == "attendance_event":
            trace_stages[event["trace_id"]].add(event.get("stage"))
    return all(
        {"Ingestion", "Recognition", "Intelligence", "Confidence", "Storage"}.issubset(stages)
        for stages in trace_stages.values()
    )


def main() -> int:
    reset_logs()
    bridge_logs: Deque[str] = deque(maxlen=80)
    env = os.environ.copy()
    env["HIAS_LOG_DIR"] = str((ROOT.parent / "logs").resolve())
    env["PYTHONUNBUFFERED"] = "1"

    bridge_proc = subprocess.Popen(
        [sys.executable, "pravah_bridge.py"],
        cwd=str(ROOT),
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    reader = Thread(target=read_stream, args=(bridge_proc.stdout, bridge_logs), daemon=True)
    reader.start()

    try:
        wait_for_bridge()
        batch_results = run_batch(RUN_COUNT, RUN_INTERVAL_SECONDS)
        time.sleep(2)

        fetch_all = requests.get(f"{BRIDGE_URL}/fetch-all-events", params={"limit": 200}, timeout=5).json()
        live_events = requests.get(f"{BRIDGE_URL}/events/live", params={"limit": 50}, timeout=5).json()
        review_queue = requests.get(f"{BRIDGE_URL}/review-queue", timeout=5).json()
        system_status = requests.get(f"{BRIDGE_URL}/system-status", timeout=5).json()

        records = fetch_all["records"]
        route_counts = Counter(record["route"] for record in records)
        observability_events = [
            event
            for event in live_events["events"]
            if event["source"] == "observability"
        ]

        assert len(records) >= RUN_COUNT, "Expected one storage record per run"
        assert fetch_all["hash_chain_valid"], "Hash chain validation failed"
        assert route_counts["AUTO"] > 0, "AUTO routing was not observed"
        assert route_counts["REVIEW"] > 0, "REVIEW routing was not observed"
        assert route_counts["REJECT"] > 0, "REJECT routing was not observed"
        assert any(event["event_type"] == "attendance_event" for event in observability_events)
        assert any(event["event_type"] == "system_metric" for event in observability_events)
        assert system_status["failure_count"] > 0, "Failure events were not observed"

        failure_trace_ids = [
            event["trace_id"]
            for event in load_event_log()
            if event.get("event_type") == "failure_event"
        ]
        assert failure_trace_ids, "Failure events were not persisted to the observability log"

        trace_id = records[0]["trace_id"]
        trace_payload = requests.get(
            f"{BRIDGE_URL}/fetch-by-trace",
            params={"trace_id": trace_id},
            timeout=5,
        ).json()
        failure_trace_payload = requests.get(
            f"{BRIDGE_URL}/fetch-by-trace",
            params={"trace_id": failure_trace_ids[0]},
            timeout=5,
        ).json()

        all_trace_events = trace_payload["event_records"]
        continuity_ok = validate_trace_continuity(all_trace_events)
        failure_visible = any(
            event.get("event_type") == "failure_event"
            for event in failure_trace_payload["event_records"]
        )

        print("HIAS Validation Summary")
        print(f"- Runs executed: {len(batch_results)}")
        print(f"- Stored records: {len(records)}")
        print(f"- Hash chain valid: {fetch_all['hash_chain_valid']}")
        print(
            f"- Routing counts: AUTO={route_counts['AUTO']} REVIEW={route_counts['REVIEW']} "
            f"REJECT={route_counts['REJECT']}"
        )
        print(f"- Review queue size: {review_queue['count']}")
        print(f"- Failure events seen: {system_status['failure_count']}")
        print(f"- Trace continuity sample ({trace_id}): {continuity_ok}")
        print(f"- Failure trace visible via API ({failure_trace_ids[0]}): {failure_visible}")
        print("- Sample storage record:")
        print(records[0])
        print("- Recent Pravah bridge logs:")
        for line in list(bridge_logs)[-10:]:
            print(line)

        if not continuity_ok:
            raise AssertionError("Trace continuity validation failed")
        if not failure_visible:
            raise AssertionError("Failure trace was not visible via /fetch-by-trace")

        return 0
    finally:
        bridge_proc.terminate()
        try:
            bridge_proc.wait(timeout=5)
        except subprocess.TimeoutExpired:  # pragma: no cover - cleanup path
            bridge_proc.kill()


if __name__ == "__main__":
    raise SystemExit(main())
