import asyncio
import json
import uuid
from confluent_kafka import Producer, Consumer

BROKER = "localhost:9092"

TOPIC_NEEDS_PROCESSING = "sample-needs-processing"
TOPIC_DONE             = "sample-done"
TOPIC_CRASHED          = "sample-crashed"

_consumer: Consumer | None = None
_GROUP_ID = f"host-{uuid.uuid4()}"

def get_consumer() -> Consumer:
    global _consumer
    if _consumer is None:
        _consumer = Consumer({
            "bootstrap.servers": BROKER,
            "group.id": _GROUP_ID,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": True,
        })
        _consumer.subscribe([TOPIC_NEEDS_PROCESSING])
    return _consumer

async def publish(topic: str, payload: dict):
    loop = asyncio.get_event_loop()
    def _produce():
        p = Producer({"bootstrap.servers": BROKER})
        p.produce(topic, json.dumps(payload).encode())
        p.flush()
    await loop.run_in_executor(None, _produce)

async def poll(timeout: float = 10.0):
    loop = asyncio.get_event_loop()
    def _consume():
        c = get_consumer()
        deadline = timeout
        while deadline > 0:
            msg = c.poll(timeout=1.0)
            if msg is not None and not msg.error():
                return json.loads(msg.value())
            deadline -= 1.0
        return None
    return await loop.run_in_executor(None, _consume)
