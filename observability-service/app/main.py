import sys
import os
import uuid
import time

# Ensure the parent directory is in sys.path so 'app.services' can be resolved
# regardless of what directory the user runs this script from.
current_dir = os.path.dirname(os.path.abspath(__file__))
parent_dir = os.path.dirname(current_dir)
if parent_dir not in sys.path:
    sys.path.insert(0, parent_dir)

from app.services import (
    ingest_data,
    recognize_pattern,
    apply_intelligence,
    calculate_confidence,
    store_result
)

def run_pipeline():
    trace_id = str(uuid.uuid4())
    print("\n" + "="*50)
    print(f"Starting new trace execution: {trace_id}")
    print("="*50)
    
    # Phase 1: Ingestion
    try:
        data = ingest_data(trace_id, {"raw_data": "sample_video_buffer"})
    except Exception as e:
        print(f"[{trace_id}] Pipeline stopped during Ingestion: {e}")
        return
        
    # Phase 2: Recognition
    try:
        pattern = recognize_pattern(trace_id, data)
    except Exception as e:
        print(f"[{trace_id}] Recognition failed ({e}). Implementing graceful fallback...")
        pattern = {"pattern": "fallback_noise_filtered"}
        
    # Phase 3: Intelligence
    try:
        intel = apply_intelligence(trace_id, pattern)
    except Exception as e:
        print(f"[{trace_id}] Pipeline stopped during Intelligence: {e}")
        return
        
    # Phase 4: Confidence
    try:
        conf = calculate_confidence(trace_id, intel)
    except Exception as e:
        print(f"[{trace_id}] Pipeline stopped during Confidence: {e}")
        return
        
    # Phase 5: Storage
    try:
        store_result(trace_id, conf)
    except Exception as e:
        print(f"[{trace_id}] Pipeline stopped during Storage: {e}")
        return
        
    print(f"[{trace_id}] Pipeline Execution Completed Successfully.")

if __name__ == "__main__":
    print("Starting Continuous Observability Simulator...")
    # Run the pipeline continuously to generate various events, latency, and failures
    try:
        while True:
            run_pipeline()
            time.sleep(2)
    except KeyboardInterrupt:
        print("\nSimulator stopped by user.")
    finally:
        print("\nWaiting 2 seconds to allow background emitter threads to flush...")
        time.sleep(2)
