
import os
import json
import time
import argparse

import redis
from redis.exceptions import ResponseError


# Redis configuration
REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))

# Redis Stream names
TASK_STREAM = "documind:tasks"
RESULT_STREAM = "documind:results"

# Consumer Group shared by all workers
CONSUMER_GROUP = "documind_workers"


def connect_redis():
    """Connect to Redis."""
    client = redis.Redis(
        host=REDIS_HOST,
        port=REDIS_PORT,
        decode_responses=True
    )

    client.ping()
    print("Connected to Redis successfully!")

    return client


def create_consumer_group(client):
    """Create the consumer group if it doesn't exist."""
    try:
        client.xgroup_create(
            name=TASK_STREAM,
            groupname=CONSUMER_GROUP,
            id="0",
            mkstream=True
        )
        print(f"Consumer group '{CONSUMER_GROUP}' created.")

    except ResponseError as error:
        if "BUSYGROUP" in str(error):
            print("Consumer group already exists.")
        else:
            raise


def process_task(task_data):
    """Process one document task."""
    payload = json.loads(task_data["payload"])

    print(f"Processing document: {payload.get('document_id')}")

    # Simulate document processing for now
    time.sleep(1)

    return {
        "status": "completed",
        "document_id": payload.get("document_id"),
        "message": "Document processed successfully"
    }


def publish_result(client, task_id, worker_id, result):
    """Publish the processing result to Redis."""
    client.xadd(
        RESULT_STREAM,
        {
            "task_id": task_id,
            "worker_id": worker_id,
            "result": json.dumps(result)
        }
    )


def run_worker(worker_id):
    """Main worker execution loop."""
    client = connect_redis()
    create_consumer_group(client)

    print(f"{worker_id} is running and waiting for tasks...")

    while True:
        messages = client.xreadgroup(
            groupname=CONSUMER_GROUP,
            consumername=worker_id,
            streams={TASK_STREAM: ">"},
            count=1,
            block=5000
        )

        if not messages:
            continue

        for stream_name, tasks in messages:
            for message_id, task_data in tasks:

                task_id = task_data.get("task_id")

                print(f"{worker_id} received task {task_id}")

                try:
                    result = process_task(task_data)

                    publish_result(
                        client,
                        task_id,
                        worker_id,
                        result
                    )

                    # Acknowledge successful processing
                    client.xack(
                        TASK_STREAM,
                        CONSUMER_GROUP,
                        message_id
                    )

                    print(f"{worker_id} completed task {task_id}")

                except Exception as error:
                    print(f"{worker_id} failed task {task_id}: {error}")
                    # Leave the message pending for recovery.


if __name__ == "__main__":
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--worker-id",
        required=True,
        help="Unique ID for this worker"
    )

    args = parser.parse_args()

    run_worker(args.worker_id)