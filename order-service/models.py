from datetime import datetime
from decimal import Decimal
from uuid import UUID

from sqlalchemy import (
    String,
    Integer,
    Numeric,
    DateTime,
    func,
)
from sqlalchemy.orm import Mapped, mapped_column

from database import Base


class Order(Base):
    __tablename__ = "orders"

    id: Mapped[UUID] = mapped_column(primary_key=True)

    product_id: Mapped[str] = mapped_column(String(100))

    quantity: Mapped[int] = mapped_column(Integer)

    amount: Mapped[Decimal] = mapped_column(Numeric(12, 2))

    status: Mapped[str] = mapped_column(
        String(20),
        default="PENDING",
    )

    payment_status: Mapped[str] = mapped_column(
        String(20),
        default="PENDING",
    )

    inventory_status: Mapped[str] = mapped_column(
        String(20),
        default="PENDING",
    )
    
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
    )