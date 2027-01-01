import os
import json
import time
import argparse

import redis
from redis.exceptions import ResponseError

from workers.retry import handle_failure
from workers.heartbeat import WorkerHeartbeat
from workers.failure_simulator import simulate_failure

REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))

TASK_STREAM = "documind:tasks"
RESULT_STREAM = "documind:results"
CONSUMER_GROUP = "documind_workers"

# A task must be idle for 30 seconds before another worker claims it.
MIN_IDLE_TIME = 30000
IDEMPOTENCY_TTL = 7 * 24 * 60 * 60  # 7 days

def connect_redis():
    client = redis.Redis(
        host=REDIS_HOST,
        port=REDIS_PORT,
        decode_responses=True,
        socket_connect_timeout=5,
        socket_timeout=10
    )

    client.ping()
    print("Connected to Redis successfully!")

    return client


def create_consumer_group(client):
    try:
        client.xgroup_create(
            name=TASK_STREAM,
            groupname=CONSUMER_GROUP,
            id="0",
            mkstream=True
        )
        print("Consumer group created.")

    except ResponseError as error:
        if "BUSYGROUP" in str(error):
            print("Consumer group already exists.")
        else:
            raise


def process_task(task_data):
    payload = json.loads(task_data["payload"])

    print(f"Processing document: {payload.get('document_id')}")
    time.sleep(1)

    return {
        "status": "completed",
        "document_id": payload.get("document_id"),
        "message": "Document processed successfully"
    }


def publish_result_once(client, task_id, worker_id, result, message_id):
    """
    Atomically publish a result, record its task ID,
    and acknowledge the task.
    """

    processed_key = f"documind:processed:{task_id}"

    script = """
    if redis.call('EXISTS', KEYS[1]) == 1 then
        redis.call('XACK', KEYS[2], ARGV[1], ARGV[2])
        return 0
    end

    redis.call(
        'XADD', KEYS[3], '*',
        'task_id', ARGV[3],
        'worker_id', ARGV[4],
        'result', ARGV[5]
    )

    redis.call('SET', KEYS[1], '1', 'EX', ARGV[6])

    redis.call('XACK', KEYS[2], ARGV[1], ARGV[2])

    return 1
    """

    return client.eval(
        script,
        3,
        processed_key,
        TASK_STREAM,
        RESULT_STREAM,
        CONSUMER_GROUP,
        message_id,
        task_id,
        worker_id,
        json.dumps(result),
        IDEMPOTENCY_TTL
    )



def handle_task(client, message_id, task_data, worker_id):
    task_id = task_data.get("task_id")

    print(f"{worker_id} received task {task_id}")

    try:
        simulate_failure(worker_id, task_data)
        result = process_task(task_data)

        published = publish_result_once(
            client,
            task_id,
            worker_id,
            result,
            message_id
        )

        if published:
            print(f"{worker_id} completed task {task_id}")
        else:
            print(f"Duplicate task {task_id}: result already exists.")

    except Exception as error:
        print(f"{worker_id} failed task {task_id}: {error}")

        handle_failure(
            client,
            message_id,
            task_data,
            error
        )


def recover_pending_tasks(client, worker_id):
    """Claim tasks abandoned by workers for at least 30 seconds."""
    try:
        next_id, messages, deleted_ids = client.xautoclaim(
            name=TASK_STREAM,
            groupname=CONSUMER_GROUP,
            consumername=worker_id,
            min_idle_time=MIN_IDLE_TIME,
            start_id="0-0",
            count=1
        )

        for message_id, task_data in messages:
            print(f"{worker_id} recovered abandoned task {message_id}")
            handle_task(client, message_id, task_data, worker_id)

    except ResponseError as error:
        print(f"Recovery error: {error}")



def run_worker(worker_id):
    client = connect_redis()
    create_consumer_group(client)

    heartbeat = WorkerHeartbeat(client, worker_id)
    heartbeat.start()

    print(f"{worker_id} is running and waiting for tasks...")

    try:
        while True:
            recover_pending_tasks(client, worker_id)

            try:
                messages = client.xreadgroup(
                    groupname=CONSUMER_GROUP,
                    consumername=worker_id,
                    streams={TASK_STREAM: ">"},
                    count=1,
                    block=5000
                )

            except redis.exceptions.TimeoutError:
                print(f"{worker_id}: Redis read timed out. Retrying...")
                continue

            except redis.exceptions.ConnectionError as error:
                print(f"{worker_id}: Redis connection error: {error}")
                time.sleep(2)
                continue

            for stream_name, tasks in messages:
                for message_id, task_data in tasks:
                    handle_task(
                        client,
                        message_id,
                        task_data,
                        worker_id
                    )

    except KeyboardInterrupt:
        print(f"{worker_id} is shutting down...")

    finally:
        heartbeat.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--worker-id", required=True)
    args = parser.parse_args()

    run_worker(args.worker_id)