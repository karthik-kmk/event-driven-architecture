
import json
from datetime import datetime, timezone
from uuid import UUID, uuid4, uuid5, NAMESPACE_URL

from confluent_kafka import Consumer, KafkaException
from sqlalchemy import select

from database import SessionLocal
from models import Product, Reservation
from producer import publish_event


consumer = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": "inventory-group",
    "client.id": "inventory-service",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
})


def process_event(event: dict):
    data = event["data"]

    order_id = UUID(data["order_id"])
    product_id = data["product_id"]
    quantity = data["quantity"]

    with SessionLocal() as db:
        product = db.scalar(
            select(Product)
            .where(Product.id == product_id)
            .with_for_update()
        )

        reservation = db.scalar(
            select(Reservation).where(
                Reservation.order_id == order_id
            )
        )

        if reservation is not None:
            status = reservation.status

        elif product is None:
            status = "REJECTED"

        else:
            if product.available_quantity >= quantity:
                product.available_quantity -= quantity
                status = "RESERVED"
            else:
                status = "REJECTED"

            reservation = Reservation(
                id=uuid4(),
                order_id=order_id,
                product_id=product_id,
                quantity=quantity,
                status=status,
            )

            db.add(reservation)

        db.commit()

        topic = (
            "inventory.reserved"
            if status == "RESERVED"
            else "inventory.rejected"
        )

        result = {
            "event_id": str(
                uuid5(NAMESPACE_URL, f"{topic}:{order_id}")
            ),
            "event_type": topic,
            "event_version": 1,
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "source": "inventory-service",
            "data": {
                "order_id": str(order_id),
                "product_id": product_id,
                "quantity": quantity,
                "status": status,
            },
        }

        publish_event(
            topic=topic,
            key=str(order_id),
            event=result,
        )


def start_consumer():
    consumer.subscribe(["order.created"])

    print("Inventory consumer started")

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

            print("Offset committed")

    except KeyboardInterrupt:
        print("Stopping inventory consumer")

    finally:
        consumer.close()
