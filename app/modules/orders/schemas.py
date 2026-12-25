from typing import Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, model_validator

OrderStatus = Literal[
    "PLACED",
    "ACCEPTED",
    "READY",
    "PICKED_UP",
    "DELIVERED",
    "CANCELLED",
]


class DeliveryLocation(BaseModel):
    model_config = ConfigDict(extra="forbid")

    lat: float = Field(ge=-90, le=90)
    lng: float = Field(ge=-180, le=180)


class OrderItemInput(BaseModel):
    model_config = ConfigDict(extra="ignore")

    name: str = Field(min_length=1, max_length=120)
    quantity: int = Field(default=1, ge=1, le=50)
    unit_price: float = Field(gt=0, le=100_000)

    @model_validator(mode="before")
    @classmethod
    def accept_common_aliases(cls, data: object) -> object:
        if isinstance(data, dict):
            normalized = dict(data)
            if "quantity" not in normalized and "qty" in normalized:
                normalized["quantity"] = normalized["qty"]
            if "unit_price" not in normalized and "price" in normalized:
                normalized["unit_price"] = normalized["price"]
            return normalized
        return data


class CreateOrderRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    restaurant_id: UUID
    items: list[OrderItemInput] = Field(min_length=1, max_length=50)
    delivery_location: DeliveryLocation | None = None
    delivery_lat: float | None = Field(default=None, ge=-90, le=90)
    delivery_lng: float | None = Field(default=None, ge=-180, le=180)
    currency: str = Field(default="INR", min_length=3, max_length=3)
    notes: str | None = Field(default=None, max_length=500)

    @model_validator(mode="after")
    def resolve_delivery_coords(self) -> "CreateOrderRequest":
        if self.delivery_location is None:
            if self.delivery_lat is None or self.delivery_lng is None:
                raise ValueError("Provide delivery_location {lat, lng} or both delivery_lat and delivery_lng")
            self.delivery_location = DeliveryLocation(lat=self.delivery_lat, lng=self.delivery_lng)
        else:
            self.delivery_lat = self.delivery_location.lat
            self.delivery_lng = self.delivery_location.lng
        return self


class UpdateOrderStatusRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    status: OrderStatus
    reason: str | None = Field(default=None, max_length=300)


class OrderResponse(BaseModel):
    id: str
    status: OrderStatus
    total: float
    total_cents: int
    currency: str
    payment_status: str
    dispatch_status: str
    customer_id: str
    restaurant_id: str
    rider_id: str | None = None
    items: list[dict[str, object]]
    delivery_location: DeliveryLocation
    surge_multiplier: float = 1.0
    batch_id: str | None = None
    dispatch_attempts: int = 0
    eta_seconds: int | None = None
    distance_km: float | None = None
    delay_reason: str | None = None
    notes: str | None = None
    placed_at: str
    paid_at: str | None = None
    accepted_at: str | None = None
    ready_at: str | None = None
    assigned_at: str | None = None
    picked_up_at: str | None = None
    delivered_at: str | None = None
    cancelled_at: str | None = None
