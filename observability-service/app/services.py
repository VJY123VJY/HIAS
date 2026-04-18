import time
import random
import uuid
from .emitter import ObservabilityEmitter
from .hooks import observe_stage

# Initialize emitter for backend services
emitter = ObservabilityEmitter(service_name="backend_services")

@observe_stage("Ingestion", emitter)
def ingest_data(trace_id: str, payload: dict):
    print(f"[Ingestion] Processing trace: {trace_id}")
    time.sleep(random.uniform(0.1, 0.3))
    return {"status": "ingested", "size": len(payload)}

@observe_stage("Recognition", emitter)
def recognize_pattern(trace_id: str, data: dict):
    print(f"[Recognition] Processing trace: {trace_id}")
    time.sleep(random.uniform(0.2, 0.5))
    
    # Input validation and preprocessing to reduce noise
    if not data or "status" not in data:
        raise ValueError("Invalid input data passed to Recognition")
    
    # After preprocessing, probability of noise failure is reduced significantly
    if random.random() < 0.01:
        raise ValueError("Simulated Recognition Failure (Noise detected despite preprocessing)")
        
    return {"pattern": "detected"}

@observe_stage("Intelligence", emitter)
def apply_intelligence(trace_id: str, state: dict):
    print(f"[Intelligence] Processing trace: {trace_id}")
    time.sleep(random.uniform(0.3, 0.6))
    return {"intelligence_score": 0.95}

@observe_stage("Confidence", emitter)
def calculate_confidence(trace_id: str, intel_state: dict):
    print(f"[Confidence] Processing trace: {trace_id}")
    time.sleep(random.uniform(0.1, 0.2))
    return {"confidence_interval": 99.9}

@observe_stage("Storage", emitter)
def store_result(trace_id: str, final_state: dict):
    print(f"[Storage] Processing trace: {trace_id}")
    max_retries = 3
    
    for attempt in range(max_retries):
        time.sleep(random.uniform(0.1, 0.4))
        # Simulate network drop
        if random.random() < 0.1:
            print(f"[{trace_id}] [Storage] Connection lost to Bucket Layer on attempt {attempt + 1}. Retrying...")
            if attempt == max_retries - 1:
                raise IOError("Connection lost to Bucket Layer after max retries")
            time.sleep(0.5)  # Backoff before retry
            continue
            
        return {"stored": True}
