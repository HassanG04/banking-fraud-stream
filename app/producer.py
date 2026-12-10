import json
import random
import time

from kafka import KafkaProducer
from events import BROKER, TOPIC, transaction


def connect():
    return KafkaProducer(bootstrap_servers=BROKER, acks="all", retries=5,
                         key_serializer=lambda key: key.encode(),
                         value_serializer=lambda value: json.dumps(value, allow_nan=False).encode())


def publish(client, event):
    return client.send(TOPIC, key=event["transaction_id"], value=event).get(timeout=30)


if __name__ == "__main__":
    rng = random.Random()
    client = connect()
    try:
        while True:
            publish(client, transaction(rng, rng.random() < 0.08))
            time.sleep(0.5)
    finally:
        client.close()
