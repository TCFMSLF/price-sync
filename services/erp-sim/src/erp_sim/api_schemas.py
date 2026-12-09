from datetime import datetime
from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict

from erp_sim.models import OutboxEvent, Product
from erp_sim.schemas import Price, PriceVersion


class PriceChangeRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    newPrice: Price
    expectedPriceVersion: PriceVersion


class PriceChangeResponse(BaseModel):
    productId: str
    oldPrice: str
    newPrice: str
    currency: str
    priceVersion: int
    eventId: UUID


class ProductOut(BaseModel):
    id: str
    name: str
    price: str
    currency: str
    priceVersion: int
    updatedAt: datetime

    @classmethod
    def from_model(cls, product: Product) -> "ProductOut":
        return cls(
            id=product.id,
            name=product.name,
            price=f"{product.price:.2f}",
            currency=product.currency,
            priceVersion=product.price_version,
            updatedAt=product.updated_at,
        )


class OutboxEventOut(BaseModel):
    id: UUID
    aggregateType: str
    aggregateId: str
    eventType: str
    payload: dict[str, Any]
    createdAt: datetime
    publishedAt: datetime | None
    attempts: int
    lastError: str | None
    status: Literal["published", "pending", "error"]

    @classmethod
    def from_model(cls, event: OutboxEvent) -> "OutboxEventOut":
        if event.published_at is not None:
            event_status: Literal["published", "pending", "error"] = "published"
        elif event.last_error:
            event_status = "error"
        else:
            event_status = "pending"
        return cls(
            id=event.id,
            aggregateType=event.aggregate_type,
            aggregateId=event.aggregate_id,
            eventType=event.event_type,
            payload=event.payload,
            createdAt=event.created_at,
            publishedAt=event.published_at,
            attempts=event.attempts,
            lastError=event.last_error,
            status=event_status,
        )
