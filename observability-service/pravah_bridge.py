from fastapi import FastAPI, Request
import json
import uvicorn
import os

app = FastAPI()

LOG_FILE = "/app/logs/observability_signals.jsonl"

@app.post("/events")
async def receive_event(request: Request):
    payload = await request.json()
    
    # Store directly to structured log file simulating bucket/storage layer
    with open(LOG_FILE, "a", encoding="utf-8") as f:
        f.write(json.dumps(payload) + "\n")
        
    # Also log to stdout for the docker compose logs testing / visual proof
    print(f"[Pravah Bridge] Received [{payload.get('event_type')}] -> Trace ID: {payload.get('trace_id')} | Source: {payload.get('service_name')}")
    
    return {"status": "received"}

if __name__ == "__main__":
    os.makedirs(os.path.dirname(LOG_FILE), exist_ok=True)
    uvicorn.run(app, host="0.0.0.0", port=8080)
