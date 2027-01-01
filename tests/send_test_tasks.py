
import json
import uuid
import redis

client = redis.Redis(
    host="localhost",
    port=6379,
    decode_responses=True
)

client.ping()

TASK_STREAM = "documind:tasks"

for i in range(1, 11):
    task_id = str(uuid.uuid4())

    payload = {
        "document_id": f"DOC-{i}",
        "filename": f"document_{i}.txt"
    }

    message_id = client.xadd(
        TASK_STREAM,
        {
            "task_id": task_id,
            "payload": json.dumps(payload)
        }
    )

    print(f"Published DOC-{i} | Redis ID: {message_id}")

print("\n10 test tasks published successfully!")