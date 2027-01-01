import json

MAX_RETRIES = 3

TASK_STREAM = "documind:tasks"
DLQ_STREAM = "documind:dead_letters"
CONSUMER_GROUP = "documind_workers"


def handle_failure(client, message_id, task_data, error):
    task_id = task_data.get("task_id")

    retry_key = f"documind:retries:{task_id}"

    retries = client.incr(retry_key)
    client.expire(retry_key, 7 * 24 * 60 * 60)

    print(f"Task {task_id} failed. Attempt {retries}/{MAX_RETRIES}")

    if retries >= MAX_RETRIES:
        client.xadd(
            DLQ_STREAM,
            {
                "task_id": task_id,
                "original_message": json.dumps(task_data),
                "error": str(error),
                "attempts": str(retries)
            }
        )

        client.xack(
            TASK_STREAM,
            CONSUMER_GROUP,
            message_id
        )

        print(f"Task {task_id} moved to dead letter stream.")

    # Below MAX_RETRIES, leave the task pending.
    # XAUTOCLAIM will make it available for another attempt.