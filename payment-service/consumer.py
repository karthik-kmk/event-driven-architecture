
import json
from datetime import datetime, timezone
from decimal import Decimal
from uuid import UUID, uuid4

from confluent_kafka import Consumer, KafkaException
from sqlalchemy import select

from database import SessionLocal
from models import Payment
from producer import publish_event


consumer = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": "payment-group",
    "client.id": "payment-service",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
})


def process_event(event: dict):
    data = event["data"]
    order_id = UUID(data["order_id"])

    with SessionLocal() as db:
        payment = db.scalar(
            select(Payment).where(
                Payment.order_id == order_id
            )
        )

        if payment is None:
            payment = Payment(
                id=uuid4(),
                order_id=order_id,
                amount=Decimal(data["amount"]),
                status="COMPLETED",
            )

            db.add(payment)
            db.commit()
            db.refresh(payment)

        result = {
            "event_id": str(payment.id),
            "event_type": "payment.completed",
            "event_version": 1,
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "source": "payment-service",
            "data": {
                "payment_id": str(payment.id),
                "order_id": str(payment.order_id),
                "amount": str(payment.amount),
                "status": payment.status,
            },
        }

        publish_event(
            topic="payment.completed",
            key=str(order_id),
            event=result,
        )


def start_consumer():
    consumer.subscribe(["order.created"])

    print("Payment consumer started")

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
        print("Stopping payment consumer")

    finally:
        consumer.close()
