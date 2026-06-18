import asyncio
import json
from pathlib import Path
import websockets
from run import run

config_path = Path(__file__).resolve().parent.parent / "config.json"
with open(config_path, "r") as f:
    config = json.load(f)

PORT = config["port"]
HOST_URL = f"ws://localhost:{PORT}/workers-wants-to-connect"

async def run_worker(worker_name: str = "worker"):
    async with websockets.connect(HOST_URL) as ws:
        msg = json.loads(await ws.recv())
        task = msg.get("task")

        if not task:
            print(f"[{worker_name}] No samples available.")
            return

        sample_id = task["sampleId"]
        print(f"[{worker_name}] Got task: {sample_id}")

        await asyncio.get_event_loop().run_in_executor(None, run, sample_id, worker_name)

        await ws.send(json.dumps({
            "sampleId": sample_id,
            "status":   "done",
        }))
        print(f"[{worker_name}] Reported done.")

async def main(n: int = 3):
    await asyncio.gather(*[run_worker(f"worker-{i+1}") for i in range(n)])

if __name__ == "__main__":
    asyncio.run(main(n=3))