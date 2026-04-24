import hashlib
import json
import os
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List


GENESIS_HASH = "GENESIS"


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _resolve_log_dir() -> Path:
    configured = os.environ.get("HIAS_LOG_DIR")
    if configured:
        return Path(configured)
    return Path(__file__).resolve().parents[2] / "logs"


LOG_DIR = _resolve_log_dir()
EVENT_LOG_FILE = LOG_DIR / "observability_signals.jsonl"
STORAGE_LOG_FILE = LOG_DIR / "storage_records.jsonl"


def ensure_log_dir() -> None:
    LOG_DIR.mkdir(parents=True, exist_ok=True)


def canonical_json(data: Any) -> str:
    return json.dumps(data, sort_keys=True, separators=(",", ":"), ensure_ascii=True)


def compute_hash(prev_hash: str, data: Any) -> str:
    payload = f"{prev_hash}{canonical_json(data)}".encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def append_jsonl(path: Path, payload: Dict[str, Any]) -> Dict[str, Any]:
    ensure_log_dir()
    with path.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(payload, ensure_ascii=True) + "\n")
    return payload


def load_jsonl(path: Path) -> List[Dict[str, Any]]:
    if not path.exists():
        return []

    rows: List[Dict[str, Any]] = []
    with path.open("r", encoding="utf-8") as handle:
        for line in handle:
            line = line.strip()
            if not line:
                continue
            rows.append(json.loads(line))
    return rows


def load_event_log() -> List[Dict[str, Any]]:
    return load_jsonl(EVENT_LOG_FILE)


def load_storage_records() -> List[Dict[str, Any]]:
    return load_jsonl(STORAGE_LOG_FILE)


def append_storage_record(
    trace_id: str,
    route: str,
    status: str,
    confidence_score: float,
    data: Dict[str, Any],
    flagged: bool = False,
    queue_name: str = "",
) -> Dict[str, Any]:
    records = load_storage_records()
    prev_hash = records[-1]["hash"] if records else GENESIS_HASH
    record_data = {
        "trace_id": trace_id,
        "route": route,
        "status": status,
        "confidence_score": confidence_score,
        "flagged": flagged,
        "queue_name": queue_name,
        "data": data,
    }

    record = {
        "record_id": str(uuid.uuid4()),
        "trace_id": trace_id,
        "timestamp": utc_now(),
        "route": route,
        "status": status,
        "confidence_score": confidence_score,
        "flagged": flagged,
        "queue_name": queue_name,
        "prev_hash": prev_hash,
        "hash": compute_hash(prev_hash, record_data),
        "data": data,
    }
    return append_jsonl(STORAGE_LOG_FILE, record)


def validate_hash_chain(records: List[Dict[str, Any]]) -> Dict[str, Any]:
    validated_records: List[Dict[str, Any]] = []
    previous_hash = GENESIS_HASH
    invalid_count = 0

    for index, record in enumerate(records, start=1):
        record_data = {
            "trace_id": record["trace_id"],
            "route": record["route"],
            "status": record["status"],
            "confidence_score": record["confidence_score"],
            "flagged": record["flagged"],
            "queue_name": record.get("queue_name", ""),
            "data": record["data"],
        }
        expected_hash = compute_hash(previous_hash, record_data)
        hash_valid = record.get("prev_hash") == previous_hash and record.get("hash") == expected_hash
        if not hash_valid:
            invalid_count += 1

        enriched = dict(record)
        enriched["hash_valid"] = hash_valid
        enriched["chain_index"] = index
        validated_records.append(enriched)
        previous_hash = record.get("hash", previous_hash)

    return {
        "hash_chain_valid": invalid_count == 0,
        "invalid_record_count": invalid_count,
        "records": validated_records,
    }


def reset_logs() -> None:
    ensure_log_dir()
    for path in (EVENT_LOG_FILE, STORAGE_LOG_FILE):
        if path.exists():
            path.unlink()
