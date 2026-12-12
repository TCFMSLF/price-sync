import asyncio
import logging
from collections.abc import Callable, Iterator
from contextlib import asynccontextmanager
from typing import Annotated

from fastapi import Depends, FastAPI, HTTPException, Request
from sqlalchemy import func, select
from sqlalchemy.orm import Session

from catalog.api_schemas import (
    AlertOut,
    AlertThresholdsOut,
    AlertThresholdsUpdate,
    ConsumerLagOut,
    EndToEndSamplesIn,
    LatencyStats,
    MonitoringResponse,
    PartitionLagOut,
    ProductOut,
    StatsResponse,
)
from catalog.config import settings
from catalog.db import SessionLocal, init_db
from catalog.models import FailedEvent, ProcessedEvent, Product
from catalog.monitoring import (
    AlertThresholds,
    ConsumerLagSnapshot,
    EndToEndLatencyTracker,
    LagHistoryTracker,
    LatencyMetrics,
    compute_latency_metrics,
    evaluate_alerts,
    measure_consumer_lag,
)

logger = logging.getLogger(__name__)


def _default_thresholds() -> AlertThresholds:
    return AlertThresholds(
        p99_latency_ms=settings.alert_p99_latency_ms,
        consumer_lag_threshold=settings.alert_consumer_lag_threshold,
        lag_growth_checks=settings.alert_lag_growth_checks,
        lag_growth_min_delta=settings.alert_lag_growth_min_delta,
    )


def _default_lag_reader() -> ConsumerLagSnapshot | None:
    return measure_consumer_lag(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        topic=settings.kafka_topic_price_updates,
        group_id=settings.kafka_consumer_group,
    )


def _metrics_to_latency_stats(metrics: LatencyMetrics | None) -> LatencyStats | None:
    if metrics is None:
        return None
    return LatencyStats(
        p95Ms=metrics.p95_ms,
        p99Ms=metrics.p99_ms,
        avgMs=metrics.avg_ms,
        maxMs=metrics.max_ms,
        sampleSize=metrics.sample_size,
    )


def _compute_stats(session: Session) -> tuple[int, int, int, LatencyStats | None]:
    processed = session.scalar(select(func.count()).select_from(ProcessedEvent)) or 0
    applied = (
        session.scalar(
            select(func.count()).select_from(ProcessedEvent).where(ProcessedEvent.applied.is_(True))
        )
        or 0
    )
    failed = session.scalar(select(func.count()).select_from(FailedEvent)) or 0

    latencies = session.scalars(
        select(ProcessedEvent.latency_ms)
        .order_by(ProcessedEvent.processed_at.desc())
        .limit(settings.latency_window_size)
    ).all()

    latency = _metrics_to_latency_stats(compute_latency_metrics(latencies))
    return processed, applied, failed, latency


async def _lag_sampling_loop(app: FastAPI) -> None:
    while True:
        try:
            lag_snapshot = await asyncio.to_thread(app.state.lag_reader)
            if lag_snapshot is not None:
                lag_history = app.state.lag_tracker.record(lag_snapshot.total_lag)
                processing_p99: float | None = None
                session_factory = getattr(app.state, "session_factory", SessionLocal)
                try:
                    with session_factory() as session:
                        _, _, _, processing_latency = _compute_stats(session)
                        if processing_latency is not None:
                            processing_p99 = float(processing_latency.p99Ms)
                except Exception as db_exc:
                    logger.debug("background stats query skipped: %s", db_exc)

                e2e_metrics = app.state.e2e_tracker.metrics()
                evaluate_alerts(
                    p99_latency_ms=processing_p99,
                    e2e_p99_latency_ms=(
                        float(e2e_metrics.p99_ms) if e2e_metrics is not None else None
                    ),
                    lag_snapshot=lag_snapshot,
                    lag_history=lag_history,
                    thresholds=app.state.alert_thresholds,
                )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning("background lag sampling failed: %s", exc)
        await asyncio.sleep(max(0.01, settings.lag_sample_interval_seconds))


@asynccontextmanager
async def lifespan(app: FastAPI):
    if not getattr(app.state, "skip_init_db", False):
        init_db()
    if not hasattr(app.state, "lag_tracker"):
        app.state.lag_tracker = LagHistoryTracker(maxlen=settings.lag_history_window_size)
    if not hasattr(app.state, "e2e_tracker"):
        app.state.e2e_tracker = EndToEndLatencyTracker(maxlen=settings.latency_window_size)
    if not hasattr(app.state, "alert_thresholds"):
        app.state.alert_thresholds = _default_thresholds()
    if not hasattr(app.state, "lag_reader"):
        app.state.lag_reader = _default_lag_reader

    sampler_task = asyncio.create_task(_lag_sampling_loop(app))
    try:
        yield
    finally:
        sampler_task.cancel()
        try:
            await sampler_task
        except asyncio.CancelledError:
            pass


app = FastAPI(title="Catalog", version="0.1.0", lifespan=lifespan)


def get_session() -> Iterator[Session]:
    with SessionLocal() as session:
        yield session


SessionDep = Annotated[Session, Depends(get_session)]


def _get_lag_tracker(request: Request) -> LagHistoryTracker:
    if not hasattr(request.app.state, "lag_tracker"):
        request.app.state.lag_tracker = LagHistoryTracker(maxlen=settings.lag_history_window_size)
    return request.app.state.lag_tracker


def _get_e2e_tracker(request: Request) -> EndToEndLatencyTracker:
    if not hasattr(request.app.state, "e2e_tracker"):
        request.app.state.e2e_tracker = EndToEndLatencyTracker(maxlen=settings.latency_window_size)
    return request.app.state.e2e_tracker


def _get_alert_thresholds(request: Request) -> AlertThresholds:
    if not hasattr(request.app.state, "alert_thresholds"):
        request.app.state.alert_thresholds = _default_thresholds()
    return request.app.state.alert_thresholds


def _get_lag_reader(request: Request) -> Callable[[], ConsumerLagSnapshot | None]:
    if not hasattr(request.app.state, "lag_reader"):
        request.app.state.lag_reader = _default_lag_reader
    return request.app.state.lag_reader


def _thresholds_to_out(thresholds: AlertThresholds) -> AlertThresholdsOut:
    return AlertThresholdsOut(
        p99LatencyMs=thresholds.p99_latency_ms,
        consumerLagThreshold=thresholds.consumer_lag_threshold,
        lagGrowthChecks=thresholds.lag_growth_checks,
        lagGrowthMinDelta=thresholds.lag_growth_min_delta,
    )


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/products", response_model=list[ProductOut])
def list_products(session: SessionDep) -> list[ProductOut]:
    products = session.scalars(select(Product).order_by(Product.id)).all()
    return [ProductOut.from_model(product) for product in products]


@app.get("/products/{product_id}", response_model=ProductOut)
def get_product(product_id: str, session: SessionDep) -> ProductOut:
    product = session.get(Product, product_id)
    if product is None:
        raise HTTPException(status_code=404, detail="product not found")
    return ProductOut.from_model(product)


@app.get("/stats", response_model=StatsResponse)
def get_stats(session: SessionDep) -> StatsResponse:
    processed, applied, failed, latency = _compute_stats(session)
    return StatsResponse(
        processed=processed,
        applied=applied,
        skipped=processed - applied,
        failed=failed,
        latency=latency,
    )


@app.post("/monitoring/e2e-samples", response_model=LatencyStats | None)
def record_e2e_samples(
    payload: EndToEndSamplesIn,
    request: Request,
) -> LatencyStats | None:
    tracker = _get_e2e_tracker(request)
    metrics = tracker.record_many(payload.latenciesMs)
    return _metrics_to_latency_stats(metrics)


@app.get("/monitoring/alerts/config", response_model=AlertThresholdsOut)
def get_alert_config(request: Request) -> AlertThresholdsOut:
    return _thresholds_to_out(_get_alert_thresholds(request))


@app.put("/monitoring/alerts/config", response_model=AlertThresholdsOut)
def update_alert_config(
    payload: AlertThresholdsUpdate,
    request: Request,
) -> AlertThresholdsOut:
    thresholds = _get_alert_thresholds(request)
    if payload.p99LatencyMs is not None:
        thresholds.p99_latency_ms = payload.p99LatencyMs
    if payload.consumerLagThreshold is not None:
        thresholds.consumer_lag_threshold = payload.consumerLagThreshold
    if payload.lagGrowthChecks is not None:
        thresholds.lag_growth_checks = payload.lagGrowthChecks
    if payload.lagGrowthMinDelta is not None:
        thresholds.lag_growth_min_delta = payload.lagGrowthMinDelta
    return _thresholds_to_out(thresholds)


@app.get("/monitoring", response_model=MonitoringResponse)
def get_monitoring(
    session: SessionDep,
    request: Request,
    record_lag: bool = True,
) -> MonitoringResponse:
    processed, applied, failed, processing_latency = _compute_stats(session)
    e2e_latency = _metrics_to_latency_stats(_get_e2e_tracker(request).metrics())
    thresholds = _get_alert_thresholds(request)
    tracker = _get_lag_tracker(request)
    lag_snapshot = _get_lag_reader(request)()

    if lag_snapshot is not None:
        lag_history = tracker.record(lag_snapshot.total_lag) if record_lag else tracker.snapshot()
        consumer_lag_out = ConsumerLagOut(
            topic=lag_snapshot.topic,
            consumerGroup=lag_snapshot.consumer_group,
            totalLag=lag_snapshot.total_lag,
            partitions=[
                PartitionLagOut(
                    partition=p.partition,
                    currentOffset=p.current_offset,
                    endOffset=p.end_offset,
                    lag=p.lag,
                )
                for p in lag_snapshot.partitions
            ],
            measuredAt=lag_snapshot.measured_at,
        )
    else:
        lag_history = tracker.snapshot()
        consumer_lag_out = None

    alerts = evaluate_alerts(
        p99_latency_ms=processing_latency.p99Ms if processing_latency is not None else None,
        e2e_p99_latency_ms=float(e2e_latency.p99Ms) if e2e_latency is not None else None,
        lag_snapshot=lag_snapshot,
        lag_history=lag_history,
        thresholds=thresholds,
    )

    return MonitoringResponse(
        status="alert" if alerts else "ok",
        processed=processed,
        applied=applied,
        skipped=processed - applied,
        failed=failed,
        latency=processing_latency,
        processingLatency=processing_latency,
        endToEndLatency=e2e_latency,
        consumerLag=consumer_lag_out,
        lagHistory=lag_history,
        thresholds=_thresholds_to_out(thresholds),
        alerts=[
            AlertOut(
                code=a.code,
                metric=a.metric,
                severity=a.severity,
                message=a.message,
                currentValue=a.current_value,
                threshold=a.threshold,
            )
            for a in alerts
        ],
    )
