import threading
import time
import redis

HEARTBEAT_PREFIX = "documind:heartbeat:"
HEARTBEAT_INTERVAL = 5
HEARTBEAT_TTL = 15


class WorkerHeartbeat:
    def __init__(self, client, worker_id):
        self.client = client
        self.worker_id = worker_id
        self.key = f"{HEARTBEAT_PREFIX}{worker_id}"
        self.stop_event = threading.Event()
        self.thread = None

    def update(self):
        self.client.set(
            self.key,
            str(time.time()),
            ex=HEARTBEAT_TTL
        )

    def run(self):
        while not self.stop_event.is_set():
            try:
                self.update()
            except redis.RedisError as error:
                print(f"Heartbeat error for {self.worker_id}: {error}")

            self.stop_event.wait(HEARTBEAT_INTERVAL)

    def start(self):
        self.update()

        self.thread = threading.Thread(
            target=self.run,
            daemon=True
        )
        self.thread.start()

        print(f"Heartbeat started for {self.worker_id}")

    def stop(self):
        self.stop_event.set()

        if self.thread:
            self.thread.join(timeout=2)

        self.client.delete(self.key)
        print(f"Heartbeat stopped for {self.worker_id}")