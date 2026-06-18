import json
import uuid
from pathlib import Path
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from kafka import publish, poll, TOPIC_NEEDS_PROCESSING, TOPIC_DONE, TOPIC_CRASHED

config_path = Path(__file__).resolve().parent.parent / "config.json"
with open(config_path, "r") as f:
    config = json.load(f)

PORT = config["port"]

WORKERS_FILE = Path(__file__).resolve().parent.parent / "workers.json"
SAMPLES_FILE = Path(__file__).resolve().parent.parent.parent / "trash" / "dumy_samples.json"

app = FastAPI()

def load_workers():
    if WORKERS_FILE.exists():
        return json.loads(WORKERS_FILE.read_text())
    return {}

def save_workers(workers: dict):
    WORKERS_FILE.write_text(json.dumps(workers, indent=2))

@app.post("/upload-samples")
async def upload_samples():
    samples = json.loads(SAMPLES_FILE.read_text())
    for sample in samples:
        await publish(TOPIC_NEEDS_PROCESSING, sample)
    return {"queued": len(samples)}

@app.websocket("/workers-wants-to-connect")
async def worker_connect(websocket: WebSocket):
    await websocket.accept()
    worker_id = str(uuid.uuid4())
    workers = load_workers()
    workers[worker_id] = {"status": "idle", "sampleId": None}
    save_workers(workers)

    try:
        sample = await poll(timeout=10.0)
        if sample is None:
            await websocket.send_text(json.dumps({"task": None}))
            return

        workers[worker_id]["sampleId"] = sample["sampleId"]
        workers[worker_id]["status"] = "processing"
        save_workers(workers)
        await websocket.send_text(json.dumps({"task": sample}))

        while True:
            raw = await websocket.receive_text()
            result = json.loads(raw)
            topic = TOPIC_DONE if result.get("status") == "done" else TOPIC_CRASHED
            await publish(topic, result)
            workers = load_workers()
            workers[worker_id].update(result)
            save_workers(workers)
    except WebSocketDisconnect:
        workers = load_workers()
        if worker_id in workers:
            if workers[worker_id]["status"] in ("idle", "processing"):
                workers[worker_id]["status"] = "disconnected"
        save_workers(workers)