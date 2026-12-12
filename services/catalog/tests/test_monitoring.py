from types import SimpleNamespace

import catalog.monitoring as monitoring_module
from catalog.consumer import IncomingMessage, _seek_back
from catalog.monitoring import (
    AlertThresholds,
    ConsumerLagSnapshot,
    EndToEndLatencyTracker,
    LagHistoryTracker,
    PartitionLag,
    compute_latency_metrics,
    evaluate_alerts,
    is_lag_growing,
    measure_consumer_lag,
)
from confluent_kafka import OFFSET_INVALID, TopicPartition


def test_compute_latency_metrics_calculates_avg_p95_p99_max():
    metrics = compute_latency_metrics(list(range(1, 101)))

    assert metrics is not None
    assert metrics.sample_size == 100
    assert metrics.avg_ms == 50.5
    assert metrics.p95_ms == 95
    assert metrics.p99_ms == 99
    assert metrics.max_ms == 100


def test_e2e_latency_tracker_computes_metrics():
    tracker = EndToEndLatencyTracker(maxlen=5)
    metrics = tracker.record_many([10.0, 20.0, 30.0, 40.0, 50.0])

    assert metrics is not None
    assert metrics.sample_size == 5
    assert metrics.avg_ms == 30.0
    assert metrics.p95_ms == 50
    assert metrics.p99_ms == 50
    assert metrics.max_ms == 50


def test_is_lag_growing_detects_consecutive_increases():
    assert is_lag_growing([0, 3, 7], growth_checks=2, min_delta=1) == (True, 7)
    assert is_lag_growing([5, 5, 5], growth_checks=2, min_delta=1) == (False, 0)
    assert is_lag_growing([10, 6, 2], growth_checks=2, min_delta=1) == (False, 0)
    assert is_lag_growing([0, 1], growth_checks=2, min_delta=1) == (False, 0)


def test_lag_history_tracker_keeps_window():
    tracker = LagHistoryTracker(maxlen=3)
    tracker.record(1)
    tracker.record(2)
    tracker.record(4)
    history = tracker.record(9)

    assert history == [2, 4, 9]


def test_evaluate_alerts_distinguishes_internal_and_e2e_p99_and_thresholds():
    lag = ConsumerLagSnapshot(
        topic="price-updates",
        consumer_group="catalog-price-sync",
        total_lag=12,
        partitions=[PartitionLag(partition=0, current_offset=8, end_offset=20, lag=12)],
        measured_at=monitoring_module.datetime.now(monitoring_module.UTC),
    )

    ok_alerts = evaluate_alerts(
        p99_latency_ms=200.0,
        e2e_p99_latency_ms=150.0,
        lag_snapshot=lag,
        lag_history=[12, 12, 12],
        thresholds=AlertThresholds(),
    )
    assert ok_alerts == []

    triggered = evaluate_alerts(
        p99_latency_ms=205.0,
        e2e_p99_latency_ms=230.0,
        lag_snapshot=lag,
        lag_history=[2, 6, 12],
        thresholds=AlertThresholds(
            p99_latency_ms=200.0,
            consumer_lag_threshold=10,
            lag_growth_checks=2,
            lag_growth_min_delta=1,
        ),
    )
    codes_to_metrics = {alert.code: alert.metric for alert in triggered}
    assert codes_to_metrics == {
        "p99_latency_exceeded": "internal_processing_p99_ms",
        "p99_e2e_latency_exceeded": "end_to_end_api_p99_ms",
        "consumer_lag_growing": "consumer_lag_growth",
        "consumer_lag_threshold_exceeded": "consumer_lag_total",
    }

    relaxed = evaluate_alerts(
        p99_latency_ms=205.0,
        e2e_p99_latency_ms=230.0,
        lag_snapshot=lag,
        lag_history=[2, 6, 12],
        thresholds=AlertThresholds(
            p99_latency_ms=300.0,
            consumer_lag_threshold=50,
            lag_growth_checks=2,
            lag_growth_min_delta=20,
        ),
    )
    assert relaxed == []


def test_seek_back_exits_when_partition_assignment_lost():
    class RevokedConsumer:
        def __init__(self):
            self.seek_calls = 0

        def assignment(self):
            return [TopicPartition("price-updates", 1)]

        def seek(self, _tp):
            self.seek_calls += 1

    consumer = RevokedConsumer()
    incoming = IncomingMessage(
        topic="price-updates",
        partition=0,
        kafka_offset=5,
        key="SKU-001",
        value="{}",
    )

    ok = _seek_back(consumer, incoming, delay=0, max_attempts=5)

    assert ok is False
    assert consumer.seek_calls == 0


def test_seek_back_stops_after_max_attempts_without_infinite_loop():
    class FailingSeekConsumer:
        def __init__(self):
            self.seek_calls = 0

        def assignment(self):
            return [TopicPartition("price-updates", 0)]

        def seek(self, _tp):
            self.seek_calls += 1
            raise RuntimeError("seek temporarily failed")

    consumer = FailingSeekConsumer()
    incoming = IncomingMessage(
        topic="price-updates",
        partition=0,
        kafka_offset=5,
        key="SKU-001",
        value="{}",
    )

    ok = _seek_back(consumer, incoming, delay=0, max_attempts=3)

    assert ok is False
    assert consumer.seek_calls == 3


def test_measure_consumer_lag_with_stub_consumer(monkeypatch):
    class FakeConsumer:
        def __init__(self, _config):
            self.closed = False

        def list_topics(self, topic, timeout=2.0):
            return SimpleNamespace(
                topics={
                    topic: SimpleNamespace(
                        error=None,
                        partitions={0: object(), 1: object()},
                    )
                }
            )

        def committed(self, partitions, timeout=2.0):
            return [
                SimpleNamespace(partition=0, offset=7),
                SimpleNamespace(partition=1, offset=OFFSET_INVALID),
            ]

        def get_watermark_offsets(self, tp, timeout=2.0, cached=False):
            if tp.partition == 0:
                return (0, 10)
            return (2, 5)

        def close(self):
            self.closed = True

    monkeypatch.setattr(monitoring_module, "Consumer", FakeConsumer)

    snapshot = measure_consumer_lag("localhost:9092", "price-updates", "group-1")

    assert snapshot is not None
    assert snapshot.total_lag == 6
    assert [(p.partition, p.current_offset, p.end_offset, p.lag) for p in snapshot.partitions] == [
        (0, 7, 10, 3),
        (1, 2, 5, 3),
    ]
