
import json

from confluent_kafka import Consumer, KafkaException


consumer = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": "notification-group",
    "client.id": "notification-service",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
})


TOPICS = [
    "order.created",
    "order.confirmed",
    "order.cancelled",
    "payment.completed",
    "payment.failed",
    "payment.refunded",
    "inventory.reserved",
    "inventory.rejected",
    "inventory.released",
]


def process_event(event: dict):
    event_type = event["event_type"]
    order_id = event["data"]["order_id"]

    match event_type:
        case "order.created":
            notification = "Order placed successfully"

        case "payment.completed":
            notification = "Payment successful"

        case "payment.failed":
            notification = "Payment failed"

        case "payment.refunded":
            notification = "Payment refunded"

        case "inventory.reserved":
            notification = "Stock reserved"

        case "inventory.rejected":
            notification = "Insufficient or unavailable stock"

        case "inventory.released":
            notification = "Stock released"

        case "order.confirmed":
            notification = "Order confirmed"

        case "order.cancelled":
            notification = "Order cancelled"

        case _:
            raise ValueError(f"Unknown event: {event_type}")

    print(f"[NOTIFICATION] {order_id} | {notification}")


def start_consumer():
    consumer.subscribe(TOPICS)

    print("Notification consumer started")

    try:
        while True:
            message = consumer.poll(timeout=1.0)

            if message is None:
                continue

            if message.error():
                raise KafkaException(message.error())

            event = json.loads(
                message.value().decode("utf-8")
            )

            print(
                f"Received: {message.topic()} | "
                f"Partition: {message.partition()} | "
                f"Offset: {message.offset()}"
            )

            process_event(event)

            consumer.commit(
                message=message,
                asynchronous=False,
            )

    except KeyboardInterrupt:
        print("Stopping notification consumer")

    finally:
        consumer.close()
