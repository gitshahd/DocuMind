import os
import time


def simulate_failure(worker_id, task_data):
    """
    Simulate worker crashes or slow processing.

    Configure using environment variables:
    FAILURE_MODE = none, crash, or slow
    FAILURE_WORKER_ID = worker to target
    FAILURE_TASK_ID = optional specific task
    SLOW_WORKER_SECONDS = delay for slow mode
    """

    mode = os.getenv("FAILURE_MODE", "none").lower()
    target_worker = os.getenv("FAILURE_WORKER_ID", "")
    target_task = os.getenv("FAILURE_TASK_ID", "")

    task_id = task_data.get("task_id", "")

    # Only affect the selected worker.
    if target_worker and worker_id != target_worker:
        return

    # Optionally affect only one specific task.
    if target_task and task_id != target_task:
        return

    if mode == "crash":
        print(f"SIMULATING CRASH: {worker_id}")
        print(f"Task {task_id} will be left pending.")

        # Terminate immediately without cleanup.
        os._exit(1)

    elif mode == "slow":
        delay = float(os.getenv("SLOW_WORKER_SECONDS", "40"))

        print(f"SIMULATING SLOW WORKER: {worker_id}")
        print(f"Sleeping for {delay} seconds...")

        time.sleep(delay)