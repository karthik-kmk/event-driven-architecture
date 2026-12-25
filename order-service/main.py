
from datetime import datetime, timezone
from uuid import uuid4

from fastapi import FastAPI, Depends
from sqlalchemy.orm import Session

from database import get_db
from models import Order
from schemas import CreateOrderRequest
from producer import publish_event

app = FastAPI(title="Order Service")


@app.post("/orders", status_code=201)
def create_order(
    request: CreateOrderRequest,
    db: Session = Depends(get_db),
):
    order = Order(
        id=uuid4(),
        product_id=request.product_id,
        quantity=request.quantity,
        amount=request.amount,
        status="PENDING",
    )

    db.add(order)
    db.commit()
    db.refresh(order)

    event = {
        "event_id": str(uuid4()),
        "event_type": "order.created",
        "event_version": 1,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "source": "order-service",
        "data": {
            "order_id": str(order.id),
            "product_id": order.product_id,
            "quantity": order.quantity,
            "amount": str(order.amount),
        },
    }

    publish_event(
        topic="order.created",
        key=str(order.id),
        event=event,
    )

    return {
        "order_id": order.id,
        "status": order.status,
    }
