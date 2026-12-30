import json
import os
import random
import uuid

from confluent_kafka import Producer

producer = Producer({"bootstrap.servers": os.environ["KAFKA_BOOTSTRAP"]})
for _ in range(100):
    order = {
        "order_id": str(uuid.uuid4()),
        "status": random.choice(["paid", "failed"]),
        "amount": round(random.uniform(5, 500), 2),
    }
    producer.produce("orders", json.dumps(order).encode())

if producer.flush(30):
    raise RuntimeError("Some messages were not delivered")
