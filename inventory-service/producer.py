
import json

from confluent_kafka import Producer

producer = Producer({
    "bootstrap.servers": "localhost:9092",
    "client.id": "inventory-service",
    "acks": "all",
    "enable.idempotence": True,
})


def publish_event(topic: str, key: str, event: dict):
    delivery_errors = []

    def delivery_callback(error, message):
        if error is not None:
            delivery_errors.append(error)
            print(f"Delivery failed: {error}")
        else:
            print(
                f"Published: {message.topic()} | "
                f"Partition: {message.partition()} | "
                f"Offset: {message.offset()}"
            )

    producer.produce(
        topic=topic,
        key=key.encode("utf-8"),
        value=json.dumps(event).encode("utf-8"),
        callback=delivery_callback,
    )

    remaining = producer.flush(timeout=10)

    if remaining or delivery_errors:
        raise RuntimeError("Kafka event delivery failed or timed out")
