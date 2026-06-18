import time

def run(sample_id: str, worker_name: str = "worker"):
    """
    main code which is being imported into the worker.py to run it, so what ever you want to do update this file you can add multiple functions in here to run anything
    """
    print(f"[{worker_name}] Downloading {sample_id}...")
    time.sleep(1)
    print(f"[{worker_name}] Download done.")

    print(f"[{worker_name}] Processing {sample_id}...")
    time.sleep(1)
    print(f"[{worker_name}] Processing done.")