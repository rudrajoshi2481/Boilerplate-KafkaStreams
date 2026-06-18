# Boilerplate: KafkaStreams

Distributed sample processing via WebSocket + Kafka.

## Run

1. Start Kafka:
```bash
bash kafka_install.sh
```

2. Start host:
```bash
uvicorn server:app --app-dir host/src --port 8000
```

3. Queue samples:
```bash
curl -X POST http://localhost:8000/upload-samples
```

4. Run workers:
```bash
python workers/src/workers.py
```

## Stack
- Host: FastAPI + Kafka (task queue)
- Worker: WebSocket client → runs `run.py` → reports result
