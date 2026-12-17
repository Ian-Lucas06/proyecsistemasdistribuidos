from datetime import datetime, timezone
from enum import Enum
from pydantic import BaseModel, Field


class OrderStatus(str, Enum):
    PENDING = "PENDING"
    PROCESSING = "PROCESSING"
    COMPLETED = "COMPLETED"
    CANCELLED = "CANCELLED"
    FAILED = "FAILED"


class OrderCreate(BaseModel):
    customer_name: str = Field(..., min_length=2, max_length=120)
    vehicle_plate: str = Field(..., min_length=3, max_length=20)
    service_type: str = Field(..., min_length=2, max_length=120)
    assigned_mechanic: str = Field(..., min_length=2, max_length=120)
    notes: str | None = Field(default=None, max_length=400)


class OrderEvent(BaseModel):
    order_id: int
    customer_name: str
    vehicle_plate: str
    service_type: str
    assigned_mechanic: str
    notes: str | None = None
    status: OrderStatus = OrderStatus.PENDING
    created_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
