
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import json
import uuid
import redis

from workers.worker import (
    publish_result_once,
    TASK_STREAM,
    RESULT_STREAM,
    CONSUMER_GROUP
)


def test_duplicate_task_produces_one_result():
    client = redis.Redis(
        host="localhost",
        port=6379,
        decode_responses=True
    )

    task_id = f"test-{uuid.uuid4()}"
    processed_key = f"documind:processed:{task_id}"

    # Create the consumer group if necessary.
    try:
        client.xgroup_create(
            TASK_STREAM,
            CONSUMER_GROUP,
            id="0",
            mkstream=True
        )
    except redis.exceptions.ResponseError as error:
        if "BUSYGROUP" not in str(error):
            raise

    # Add the same task twice with the same task ID.
    message_ids = []

    for _ in range(2):
        message_id = client.xadd(
            TASK_STREAM,
            {
                "task_id": task_id,
                "payload": json.dumps({
                    "document_id": "DUPLICATE-DOC"
                })
            }
        )
        message_ids.append(message_id)

    # Acknowledge both messages by processing them.
    results = []

    for message_id in message_ids:
        result = publish_result_once(
            client,
            task_id,
            "test-worker",
            {"status": "completed"},
            message_id
        )
        results.append(result)

    # Only the first call should publish a result.
    assert results == [1, 0]

    # Exactly one result should exist for this task.
    stored_results = client.xrange(RESULT_STREAM)

    matching_results = [
        entry for _, entry in stored_results
        if entry.get("task_id") == task_id
    ]

    assert len(matching_results) == 1

    # Clean up test data.
    client.delete(processed_key)

    print("Idempotency test passed!")


if __name__ == "__main__":
    test_duplicate_task_produces_one_result()