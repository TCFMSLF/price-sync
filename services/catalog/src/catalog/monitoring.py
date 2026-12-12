import logging
import math
from collections import deque
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from threading import Lock
from typing import Literal

from confluent_kafka import OFFSET_INVALID, Consumer, TopicPartition

logger = logging.getLogger(__name__)

AlertCode = Literal[
    "p99_latency_exceeded",
    "p99_e2e_latency_exceeded",
    "consumer_lag_growing",
    "consumer_lag_threshold_exceeded",
]
AlertMetric = Literal[
    "internal_processing_p99_ms",
    "end_to_end_api_p99_ms",
    "consumer_lag_growth",
    "consumer_lag_total",
]


@dataclass(frozen=True)
class LatencyMetrics:
    avg_ms: float
    p95_ms: int
    p99_ms: int
    max_ms: int
    sample_size: int


@dataclass(frozen=True)
class PartitionLag:
    partition: int
    current_offset: int
    end_offset: int
    lag: int


@dataclass(frozen=True)
class ConsumerLagSnapshot:
    topic: str
    consumer_group: str
    total_lag: int
    partitions: list[PartitionLag]
    measured_at: datetime


@dataclass
class AlertThresholds:
    p99_latency_ms: float = 200.0
    consumer_lag_threshold: int = 50
    lag_growth_checks: int = 2
    lag_growth_min_delta: int = 1


@dataclass(frozen=True)
class AlertItem:
    code: AlertCode
    metric: AlertMetric
    severity: Literal["warning", "critical"]
    message: str
    current_value: float
    threshold: float


def compute_percentile(sorted_values: Sequence[int | float], quantile: float) -> int:
    if not sorted_values:
        raise ValueError("sorted_values must not be empty")
    index = max(0, math.ceil(quantile * len(sorted_values)) - 1)
    return int(round(sorted_values[index]))


def compute_latency_metrics(latencies: Sequence[int | float]) -> LatencyMetrics | None:
    if not latencies:
        return None
    values = sorted(latencies)
    return LatencyMetrics(
        avg_ms=sum(values) / len(values),
        p95_ms=compute_percentile(values, 0.95),
        p99_ms=compute_percentile(values, 0.99),
        max_ms=int(round(values[-1])),
        sample_size=len(values),
    )


class EndToEndLatencyTracker:
    def __init__(self, maxlen: int = 100) -> None:
        self._samples: deque[float] = deque(maxlen=max(1, maxlen))
        self._lock = Lock()

    def record_many(self, latencies_ms: Sequence[float]) -> LatencyMetrics | None:
        with self._lock:
            for value in latencies_ms:
                self._samples.append(max(0.0, float(value)))
            return compute_latency_metrics(list(self._samples))

    def metrics(self) -> LatencyMetrics | None:
        with self._lock:
            return compute_latency_metrics(list(self._samples))

    def clear(self) -> None:
        with self._lock:
            self._samples.clear()


def measure_consumer_lag(
    bootstrap_servers: str,
    topic: str,
    group_id: str,
    timeout: float = 2.0,
) -> ConsumerLagSnapshot | None:
    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap_servers,
            "group.id": group_id,
            "enable.auto.commit": False,
        }
    )
    try:
        metadata = consumer.list_topics(topic, timeout=timeout)
        topic_metadata = metadata.topics.get(topic)
        if topic_metadata is None or topic_metadata.error is not None:
            return None

        partition_ids = sorted(topic_metadata.partitions.keys())
        if not partition_ids:
            return ConsumerLagSnapshot(
                topic=topic,
                consumer_group=group_id,
                total_lag=0,
                partitions=[],
                measured_at=datetime.now(UTC),
            )

        topic_partitions = [TopicPartition(topic, pid) for pid in partition_ids]
        committed_list = consumer.committed(topic_partitions, timeout=timeout)
        committed_map = {tp.partition: tp.offset for tp in committed_list}

        partitions: list[PartitionLag] = []
        total_lag = 0
        for pid in partition_ids:
            tp = TopicPartition(topic, pid)
            low, high = consumer.get_watermark_offsets(tp, timeout=timeout, cached=False)
            end_offset = max(0, high)
            committed_offset = committed_map.get(pid, OFFSET_INVALID)
            if committed_offset is None or committed_offset < 0:
                current_offset = max(0, low)
            else:
                current_offset = max(0, committed_offset)
            lag = max(0, end_offset - current_offset)
            total_lag += lag
            partitions.append(
                PartitionLag(
                    partition=pid,
                    current_offset=current_offset,
                    end_offset=end_offset,
                    lag=lag,
                )
            )

        return ConsumerLagSnapshot(
            topic=topic,
            consumer_group=group_id,
            total_lag=total_lag,
            partitions=partitions,
            measured_at=datetime.now(UTC),
        )
    except Exception as exc:
        logger.warning("failed to measure consumer lag: %s", exc)
        return None
    finally:
        consumer.close()


class LagHistoryTracker:
    def __init__(self, maxlen: int = 20) -> None:
        self._samples: deque[int] = deque(maxlen=max(2, maxlen))
        self._lock = Lock()

    def record(self, total_lag: int) -> list[int]:
        with self._lock:
            self._samples.append(max(0, total_lag))
            return list(self._samples)

    def snapshot(self) -> list[int]:
        with self._lock:
            return list(self._samples)

    def clear(self) -> None:
        with self._lock:
            self._samples.clear()


def is_lag_growing(
    lag_history: Sequence[int],
    growth_checks: int = 2,
    min_delta: int = 1,
) -> tuple[bool, int]:
    checks = max(1, growth_checks)
    if len(lag_history) < checks + 1:
        return False, 0

    recent = list(lag_history[-(checks + 1) :])
    strictly_growing = all(recent[i] > recent[i - 1] for i in range(1, len(recent)))
    delta = recent[-1] - recent[0]
    return strictly_growing and delta >= max(1, min_delta), max(0, delta)


def evaluate_alerts(
    *,
    p99_latency_ms: float | None,
    e2e_p99_latency_ms: float | None = None,
    lag_snapshot: ConsumerLagSnapshot | None,
    lag_history: Sequence[int],
    thresholds: AlertThresholds,
) -> list[AlertItem]:
    alerts: list[AlertItem] = []

    if p99_latency_ms is not None and p99_latency_ms > thresholds.p99_latency_ms:
        alert = AlertItem(
            code="p99_latency_exceeded",
            metric="internal_processing_p99_ms",
            severity="critical",
            message=(
                f"Internal processing p99 latency {p99_latency_ms:.1f} ms exceeded "
                f"threshold {thresholds.p99_latency_ms:.1f} ms"
            ),
            current_value=float(p99_latency_ms),
            threshold=float(thresholds.p99_latency_ms),
        )
        alerts.append(alert)
        logger.warning("ALERT [%s/%s] %s", alert.code, alert.metric, alert.message)

    if e2e_p99_latency_ms is not None and e2e_p99_latency_ms > thresholds.p99_latency_ms:
        alert = AlertItem(
            code="p99_e2e_latency_exceeded",
            metric="end_to_end_api_p99_ms",
            severity="critical",
            message=(
                f"End-to-end Catalog API p99 latency {e2e_p99_latency_ms:.1f} ms exceeded "
                f"threshold {thresholds.p99_latency_ms:.1f} ms"
            ),
            current_value=float(e2e_p99_latency_ms),
            threshold=float(thresholds.p99_latency_ms),
        )
        alerts.append(alert)
        logger.warning("ALERT [%s/%s] %s", alert.code, alert.metric, alert.message)

    if lag_snapshot is not None:
        growing, delta = is_lag_growing(
            lag_history,
            growth_checks=thresholds.lag_growth_checks,
            min_delta=thresholds.lag_growth_min_delta,
        )
        if growing:
            alert = AlertItem(
                code="consumer_lag_growing",
                metric="consumer_lag_growth",
                severity="warning",
                message=(
                    f"Consumer lag grew by +{delta} messages "
                    f"(current={lag_snapshot.total_lag}, history={list(lag_history)})"
                ),
                current_value=float(lag_snapshot.total_lag),
                threshold=float(thresholds.lag_growth_min_delta),
            )
            alerts.append(alert)
            logger.warning("ALERT [%s/%s] %s", alert.code, alert.metric, alert.message)

        if lag_snapshot.total_lag > thresholds.consumer_lag_threshold:
            alert = AlertItem(
                code="consumer_lag_threshold_exceeded",
                metric="consumer_lag_total",
                severity="critical",
                message=(
                    f"Consumer lag {lag_snapshot.total_lag} exceeded threshold "
                    f"{thresholds.consumer_lag_threshold}"
                ),
                current_value=float(lag_snapshot.total_lag),
                threshold=float(thresholds.consumer_lag_threshold),
            )
            alerts.append(alert)
            logger.warning("ALERT [%s/%s] %s", alert.code, alert.metric, alert.message)

    return alerts
