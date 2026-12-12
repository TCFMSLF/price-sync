from datetime import datetime
from typing import Literal

from pydantic import BaseModel, Field

from catalog.models import Product
from catalog.monitoring import AlertCode, AlertMetric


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


class LatencyStats(BaseModel):
    p95Ms: int
    p99Ms: int
    avgMs: float
    maxMs: int
    sampleSize: int


class StatsResponse(BaseModel):
    processed: int
    applied: int
    skipped: int
    failed: int
    latency: LatencyStats | None


class PartitionLagOut(BaseModel):
    partition: int
    currentOffset: int
    endOffset: int
    lag: int


class ConsumerLagOut(BaseModel):
    topic: str
    consumerGroup: str
    totalLag: int
    partitions: list[PartitionLagOut]
    measuredAt: datetime


class AlertThresholdsOut(BaseModel):
    p99LatencyMs: float
    consumerLagThreshold: int
    lagGrowthChecks: int
    lagGrowthMinDelta: int


class AlertThresholdsUpdate(BaseModel):
    p99LatencyMs: float | None = Field(default=None, gt=0)
    consumerLagThreshold: int | None = Field(default=None, ge=0)
    lagGrowthChecks: int | None = Field(default=None, ge=1)
    lagGrowthMinDelta: int | None = Field(default=None, ge=1)


class EndToEndSamplesIn(BaseModel):
    latenciesMs: list[float] = Field(min_length=1, max_length=1000)


class AlertOut(BaseModel):
    code: AlertCode
    metric: AlertMetric
    severity: Literal["warning", "critical"]
    message: str
    currentValue: float
    threshold: float


class MonitoringResponse(BaseModel):
    status: Literal["ok", "alert"]
    processed: int
    applied: int
    skipped: int
    failed: int
    latency: LatencyStats | None
    processingLatency: LatencyStats | None
    endToEndLatency: LatencyStats | None
    consumerLag: ConsumerLagOut | None
    lagHistory: list[int]
    thresholds: AlertThresholdsOut
    alerts: list[AlertOut]
