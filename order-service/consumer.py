
import json
from datetime import datetime, timezone
from uuid import UUID, uuid5, NAMESPACE_URL

from confluent_kafka import Consumer, KafkaException
from sqlalchemy import select

from database import SessionLocal
from models import Order
from producer import publish_event


consumer = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": "order-group",
    "client.id": "order-consumer",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
})


TOPICS = [
    "payment.completed",
    "inventory.reserved",
]


def process_event(event: dict):
    event_type = event["event_type"]
    order_id = UUID(event["data"]["order_id"])

    with SessionLocal() as db:
        order = db.scalar(
            select(Order)
            .where(Order.id == order_id)
            .with_for_update()
        )

        if order is None:
            raise ValueError(f"Order not found: {order_id}")

        if order.status == "CANCELLED":
            return

        if event_type == "payment.completed":
            order.payment_status = "COMPLETED"

        elif event_type == "inventory.reserved":
            order.inventory_status = "RESERVED"

        if (
            order.payment_status == "COMPLETED"
            and order.inventory_status == "RESERVED"
        ):
            order.status = "CONFIRMED"

        confirmed = order.status == "CONFIRMED"

        db.commit()

    if confirmed:
        result = {
            "event_id": str(
                uuid5(
                    NAMESPACE_URL,
                    f"order.confirmed:{order_id}",
                )
            ),
            "event_type": "order.confirmed",
            "event_version": 1,
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "source": "order-service",
            "data": {
                "order_id": str(order_id),
                "status": "CONFIRMED",
            },
        }

        publish_event(
            topic="order.confirmed",
            key=str(order_id),
            event=result,
        )


def start_consumer():
    consumer.subscribe(TOPICS)

    print("Order consumer started")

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
        print("Stopping order consumer")

    finally:
        consumer.close()


if __name__ == "__main__":
    start_consumer()
