import time
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from uuid import uuid4

import pytest
from catalog import api as api_module
from catalog.api import _default_lag_reader, _default_thresholds, app
from catalog.config import settings
from catalog.consumer import consume_once, run_forever
from catalog.models import ProcessedEvent, Product
from catalog.monitoring import (
    ConsumerLagSnapshot,
    EndToEndLatencyTracker,
    LagHistoryTracker,
    PartitionLag,
    measure_consumer_lag,
)
from catalog.schemas import PriceChangedEvent, PriceChangedPayload
from confluent_kafka import OFFSET_INVALID, Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
from fastapi.testclient import TestClient
from sqlalchemy import func, select
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import Session, sessionmaker

pytestmark = pytest.mark.integration

BOOTSTRAP = "localhost:9092"


def _make_event(product_id: str, price_version: int, old_price: str, new_price: str):
    return PriceChangedEvent(
        eventId=uuid4(),
        eventType="price.changed",
        schemaVersion=1,
        occurredAt=datetime.now(UTC),
        correlationId=uuid4(),
        source="test",
        payload=PriceChangedPayload(
            productId=product_id,
            priceVersion=price_version,
            oldPrice=old_price,
            newPrice=new_price,
            currency="RUB",
        ),
    )


def _publish(topic: str, event: PriceChangedEvent, partition: int | None = None) -> None:
    producer = Producer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "acks": "all",
            "enable.idempotence": True,
            "message.timeout.ms": 10000,
        }
    )
    kwargs = {
        "topic": topic,
        "key": event.payload.productId,
        "value": event.model_dump_json(),
    }
    if partition is not None:
        kwargs["partition"] = partition
    producer.produce(**kwargs)
    producer.flush(10)


def test_monitoring_api_and_configurable_thresholds(
    api_client: TestClient,
    db_session: Session,
    sample_product: Product,
):
    now = datetime.now(UTC)
    for idx in range(1, 101):
        latency = 250 if idx >= 99 else 20
        db_session.add(
            ProcessedEvent(
                event_id=uuid4(),
                product_id="SKU-001",
                price_version=idx + 1,
                occurred_at=now - timedelta(milliseconds=latency),
                processed_at=now + timedelta(milliseconds=idx),
                latency_ms=latency,
                applied=True,
            )
        )
    db_session.commit()

    lags = iter([0, 4, 10])
    app.state.lag_reader = lambda: ConsumerLagSnapshot(
        topic="price-updates",
        consumer_group="catalog-price-sync",
        total_lag=next(lags),
        partitions=[PartitionLag(partition=0, current_offset=0, end_offset=10, lag=10)],
        measured_at=datetime.now(UTC),
    )
    if hasattr(app.state, "lag_tracker"):
        app.state.lag_tracker.clear()
    if hasattr(app.state, "e2e_tracker"):
        app.state.e2e_tracker.clear()
    app.state.alert_thresholds = _default_thresholds()

    try:
        stats = api_client.get("/stats").json()
        assert stats["latency"]["p99Ms"] == 250

        api_client.get("/monitoring")
        api_client.get("/monitoring")
        third = api_client.get("/monitoring").json()

        assert third["status"] == "alert"
        assert third["processingLatency"]["p99Ms"] == 250
        assert third["endToEndLatency"] is None
        codes = {item["code"]: item["metric"] for item in third["alerts"]}
        assert codes["p99_latency_exceeded"] == "internal_processing_p99_ms"
        assert codes["consumer_lag_growing"] == "consumer_lag_growth"

        updated = api_client.put(
            "/monitoring/alerts/config",
            json={
                "p99LatencyMs": 500,
                "consumerLagThreshold": 100,
                "lagGrowthMinDelta": 50,
            },
        )
        assert updated.status_code == 200
        assert updated.json()["p99LatencyMs"] == 500

        app.state.lag_reader = lambda: ConsumerLagSnapshot(
            topic="price-updates",
            consumer_group="catalog-price-sync",
            total_lag=10,
            partitions=[PartitionLag(partition=0, current_offset=0, end_offset=10, lag=10)],
            measured_at=datetime.now(UTC),
        )
        after = api_client.get("/monitoring", params={"record_lag": False}).json()
        assert after["status"] == "ok"
        assert after["alerts"] == []
    finally:
        app.state.lag_reader = _default_lag_reader
        app.state.alert_thresholds = _default_thresholds()
        if hasattr(app.state, "lag_tracker"):
            app.state.lag_tracker.clear()
        if hasattr(app.state, "e2e_tracker"):
            app.state.e2e_tracker.clear()


def test_e2e_samples_endpoint_separates_internal_and_api_latency(
    api_client: TestClient,
    db_session: Session,
    sample_product: Product,
):
    now = datetime.now(UTC)
    db_session.add(
        ProcessedEvent(
            event_id=uuid4(),
            product_id="SKU-001",
            price_version=2,
            occurred_at=now - timedelta(milliseconds=25),
            processed_at=now,
            latency_ms=25,
            applied=True,
        )
    )
    db_session.commit()

    app.state.lag_reader = lambda: None
    if hasattr(app.state, "e2e_tracker"):
        app.state.e2e_tracker.clear()
    app.state.alert_thresholds = _default_thresholds()

    try:
        posted = api_client.post(
            "/monitoring/e2e-samples",
            json={"latenciesMs": [180.0, 225.0, 240.0]},
        )
        assert posted.status_code == 200
        assert posted.json()["p99Ms"] == 240

        body = api_client.get("/monitoring").json()
        assert body["processingLatency"]["p99Ms"] == 25
        assert body["endToEndLatency"]["p99Ms"] == 240
        assert body["status"] == "alert"
        assert len(body["alerts"]) == 1
        assert body["alerts"][0]["code"] == "p99_e2e_latency_exceeded"
        assert body["alerts"][0]["metric"] == "end_to_end_api_p99_ms"
    finally:
        app.state.lag_reader = _default_lag_reader
        app.state.alert_thresholds = _default_thresholds()
        if hasattr(app.state, "e2e_tracker"):
            app.state.e2e_tracker.clear()


def test_background_lag_sampler_feeds_ui_with_record_lag_false(
    session_factory: sessionmaker,
    db_session: Session,
    sample_product: Product,
    monkeypatch,
):
    lags = iter([0, 4, 10, 10, 10])
    app.state.lag_reader = lambda: ConsumerLagSnapshot(
        topic="price-updates",
        consumer_group="catalog-price-sync",
        total_lag=next(lags, 10),
        partitions=[PartitionLag(partition=0, current_offset=0, end_offset=10, lag=10)],
        measured_at=datetime.now(UTC),
    )
    app.state.session_factory = session_factory
    app.state.skip_init_db = True
    app.state.lag_tracker = LagHistoryTracker(maxlen=20)
    app.state.e2e_tracker = EndToEndLatencyTracker(maxlen=100)
    app.state.alert_thresholds = _default_thresholds()
    monkeypatch.setattr(api_module.settings, "lag_sample_interval_seconds", 0.02)

    def override_get_session():
        with session_factory() as session:
            yield session

    app.dependency_overrides[api_module.get_session] = override_get_session
    try:
        with TestClient(app) as client:
            deadline = time.monotonic() + 3.0
            while len(app.state.lag_tracker.snapshot()) < 3 and time.monotonic() < deadline:
                time.sleep(0.01)

            body = client.get("/monitoring", params={"record_lag": "false"}).json()
            assert body["lagHistory"][:3] == [0, 4, 10]
            codes = {item["code"] for item in body["alerts"]}
            assert "consumer_lag_growing" in codes
    finally:
        app.dependency_overrides.clear()
        app.state.lag_reader = _default_lag_reader
        app.state.alert_thresholds = _default_thresholds()
        app.state.skip_init_db = False
        if hasattr(app.state, "session_factory"):
            delattr(app.state, "session_factory")
        app.state.lag_tracker.clear()
        app.state.e2e_tracker.clear()


def test_measure_consumer_lag_against_real_kafka(
    session_factory: sessionmaker,
    sample_product: Product,
    kafka_topic: str,
):
    group_id = f"lag-test-{uuid4()}"
    for version in (2, 3, 4):
        _publish(
            kafka_topic,
            _make_event("SKU-001", version, "1299.00", f"{1200 + version}.00"),
        )

    before = measure_consumer_lag(BOOTSTRAP, kafka_topic, group_id)
    assert before is not None
    assert before.total_lag == 3

    consumer = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "group.id": group_id,
            "client.id": f"{group_id}-1",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
        }
    )
    consumer.subscribe([kafka_topic])
    try:
        consumed = 0
        deadline = time.monotonic() + 15
        while consumed < 2 and time.monotonic() < deadline:
            res = consume_once(consumer, session_factory, timeout=0.5, max_attempts=1)
            if res is not None:
                consumed += 1
        assert consumed == 2

        mid = measure_consumer_lag(BOOTSTRAP, kafka_topic, group_id)
        assert mid is not None
        assert mid.total_lag == 1

        while consumed < 3 and time.monotonic() < deadline:
            res = consume_once(consumer, session_factory, timeout=0.5, max_attempts=1)
            if res is not None:
                consumed += 1
        assert consumed == 3

        after = measure_consumer_lag(BOOTSTRAP, kafka_topic, group_id)
        assert after is not None
        assert after.total_lag == 0
    finally:
        consumer.close()


def test_multiple_consumers_and_rebalancing_without_loss(
    session_factory: sessionmaker,
    db_session: Session,
):
    for idx, name in enumerate(("Товар 1", "Товар 2", "Товар 3"), start=1):
        db_session.add(
            Product(
                id=f"SKU-00{idx}",
                name=name,
                price=Decimal("1000.00"),
                currency="RUB",
            )
        )
    db_session.commit()

    topic = f"catalog-rebalance-test-{uuid4()}"
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    admin.create_topics([NewTopic(topic, num_partitions=3, replication_factor=1)])[topic].result(
        timeout=10
    )
    group_id = f"rebalance-group-{uuid4()}"

    c1_events: list[set[int]] = []
    c2_events: list[set[int]] = []
    c2_revoked: list[set[int]] = []

    c1 = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "group.id": group_id,
            "client.id": f"{group_id}-c1",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
            "session.timeout.ms": 6000,
        }
    )
    c2 = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "group.id": group_id,
            "client.id": f"{group_id}-c2",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
            "session.timeout.ms": 6000,
        }
    )

    c1.subscribe(
        [topic],
        on_assign=lambda _c, parts: c1_events.append({p.partition for p in parts}),
    )
    c2.subscribe(
        [topic],
        on_assign=lambda _c, parts: c2_events.append({p.partition for p in parts}),
        on_revoke=lambda _c, parts: c2_revoked.append({p.partition for p in parts}),
    )

    try:
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            consume_once(c1, session_factory, timeout=0.1, max_attempts=1, retry_delay=0)
            consume_once(c2, session_factory, timeout=0.1, max_attempts=1, retry_delay=0)
            if c1_events and c2_events and (c1_events[-1] | c2_events[-1]) == {0, 1, 2}:
                break
        assert c1_events and c2_events
        assert (c1_events[-1] | c2_events[-1]) == {0, 1, 2}

        for part, sku in enumerate(("SKU-001", "SKU-002", "SKU-003")):
            _publish(topic, _make_event(sku, 2, "1000.00", "1100.00"), partition=part)

        processed_phase_1 = 0
        deadline = time.monotonic() + 15
        while processed_phase_1 < 3 and time.monotonic() < deadline:
            if consume_once(c1, session_factory, timeout=0.1, max_attempts=1, retry_delay=0):
                processed_phase_1 += 1
            if consume_once(c2, session_factory, timeout=0.1, max_attempts=1, retry_delay=0):
                processed_phase_1 += 1
        assert processed_phase_1 == 3

        c1.close()

        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            consume_once(c2, session_factory, timeout=0.1, max_attempts=1, retry_delay=0)
            if c2_events and c2_events[-1] == {0, 1, 2}:
                break
        assert c2_events[-1] == {0, 1, 2}

        for part, sku in enumerate(("SKU-001", "SKU-002", "SKU-003")):
            _publish(topic, _make_event(sku, 3, "1100.00", "1250.00"), partition=part)

        processed_phase_2 = 0
        deadline = time.monotonic() + 15
        while processed_phase_2 < 3 and time.monotonic() < deadline:
            if consume_once(c2, session_factory, timeout=0.1, max_attempts=1, retry_delay=0):
                processed_phase_2 += 1
        assert processed_phase_2 == 3

        db_session.expire_all()
        total = db_session.scalar(select(func.count()).select_from(ProcessedEvent))
        assert total == 6
        for sku in ("SKU-001", "SKU-002", "SKU-003"):
            product = db_session.get(Product, sku)
            assert product is not None
            assert product.price == Decimal("1250.00")
            assert product.price_version == 3
    finally:
        try:
            c1.close()
        except Exception:
            pass
        c2.close()
        admin.delete_topics([topic])[topic].result(timeout=10)


def test_consumer_recovers_after_temporary_postgres_outage(
    session_factory: sessionmaker,
    db_session: Session,
    sample_product: Product,
    kafka_topic: str,
):
    event = _make_event("SKU-001", 2, "1299.00", "1399.00")
    _publish(kafka_topic, event)

    group_id = f"pg-recovery-{uuid4()}"
    consumer = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "group.id": group_id,
            "client.id": f"{group_id}-1",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
        }
    )
    consumer.subscribe([kafka_topic])

    db_available = False

    def flaky_session_factory():
        if not db_available:
            raise OperationalError("SELECT 1", {}, Exception("postgres unavailable"))
        return session_factory()

    try:
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            msg = consumer.poll(0.2)
            if msg is not None and msg.error() is None:
                consumer.seek(TopicPartition(msg.topic(), msg.partition(), msg.offset()))
                break

        failed_result = consume_once(
            consumer,
            flaky_session_factory,
            timeout=1.0,
            max_attempts=1,
            retry_delay=0,
        )
        assert failed_result is None

        committed_before = consumer.committed([TopicPartition(kafka_topic, 0)], timeout=10)[0]
        assert committed_before.offset in (OFFSET_INVALID, 0)

        db_session.expire_all()
        assert db_session.get(Product, "SKU-001").price == Decimal("1299.00")

        db_available = True
        recovered = None
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            recovered = consume_once(
                consumer,
                flaky_session_factory,
                timeout=0.5,
                max_attempts=1,
                retry_delay=0,
            )
            if recovered is not None:
                break

        assert recovered is not None
        assert recovered.status == "applied"

        committed_after = consumer.committed([TopicPartition(kafka_topic, 0)], timeout=10)[0]
        assert committed_after.offset == 1

        db_session.expire_all()
        product = db_session.get(Product, "SKU-001")
        assert product is not None
        assert product.price == Decimal("1399.00")
        assert product.price_version == 2
    finally:
        consumer.close()


def test_run_forever_recreates_consumer_after_seek_failure_on_two_sequential_events(
    session_factory: sessionmaker,
    db_session: Session,
    sample_product: Product,
    kafka_topic: str,
    monkeypatch,
):
    event_1 = _make_event("SKU-001", 2, "1299.00", "1100.00")
    event_2 = _make_event("SKU-001", 3, "1100.00", "1250.00")
    _publish(kafka_topic, event_1, partition=0)
    _publish(kafka_topic, event_2, partition=0)

    group_id = f"seek-recreate-{uuid4()}"

    def _raw_consumer(suffix: str) -> Consumer:
        consumer = Consumer(
            {
                "bootstrap.servers": BOOTSTRAP,
                "group.id": group_id,
                "client.id": f"{group_id}-{suffix}",
                "auto.offset.reset": "earliest",
                "enable.auto.commit": False,
                "enable.auto.offset.store": False,
            }
        )
        consumer.subscribe([kafka_topic])
        return consumer

    class FailingSeekProxy:
        def __init__(self, inner: Consumer) -> None:
            self._inner = inner
            self.seek_calls = 0
            self.closed = False

        def poll(self, timeout: float = 1.0):
            return self._inner.poll(timeout)

        def commit(self, *args, **kwargs):
            return self._inner.commit(*args, **kwargs)

        def assignment(self):
            return self._inner.assignment()

        def seek(self, _tp):
            self.seek_calls += 1
            raise RuntimeError("simulated seek failure")

        def close(self) -> None:
            self.closed = True
            self._inner.close()

    class StoppingProxy:
        def __init__(self, inner: Consumer) -> None:
            self._inner = inner
            self.commits = 0
            self.closed = False
            self.deadline = time.monotonic() + 20.0

        def poll(self, timeout: float = 1.0):
            if self.commits >= 2 or time.monotonic() > self.deadline:
                raise KeyboardInterrupt
            return self._inner.poll(timeout)

        def commit(self, *args, **kwargs):
            res = self._inner.commit(*args, **kwargs)
            self.commits += 1
            return res

        def assignment(self):
            return self._inner.assignment()

        def seek(self, tp):
            return self._inner.seek(tp)

        def close(self) -> None:
            self.closed = True
            self._inner.close()

    fail_first_db = [True]

    def flaky_session_factory():
        if fail_first_db[0]:
            fail_first_db[0] = False
            raise OperationalError("SELECT 1", {}, Exception("temporary db outage"))
        return session_factory()

    created: list = []

    def factory():
        if not created:
            c1 = FailingSeekProxy(_raw_consumer("c1"))
            created.append(c1)
            return c1
        c2 = StoppingProxy(_raw_consumer("c2"))
        created.append(c2)
        return c2

    monkeypatch.setattr(settings, "consumer_max_attempts", 1)
    monkeypatch.setattr(settings, "consumer_retry_delay_seconds", 0.0)
    monkeypatch.setattr(settings, "consumer_poll_timeout_seconds", 0.2)
    monkeypatch.setattr(settings, "consumer_seek_max_attempts", 3)

    run_forever(factory, flaky_session_factory)

    assert len(created) == 2
    c1, c2 = created
    assert c1.seek_calls == 3
    assert c1.closed is True
    assert c2.commits == 2
    assert c2.closed is True

    db_session.expire_all()
    processed_count = db_session.scalar(select(func.count()).select_from(ProcessedEvent))
    assert processed_count == 2
    assert db_session.get(ProcessedEvent, event_1.eventId) is not None
    assert db_session.get(ProcessedEvent, event_2.eventId) is not None

    product = db_session.get(Product, "SKU-001")
    assert product is not None
    assert product.price == Decimal("1250.00")
    assert product.price_version == 3
