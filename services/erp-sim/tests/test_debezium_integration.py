import json
import os
import time
from collections.abc import Iterator
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from urllib.request import Request, urlopen
from uuid import UUID, uuid4

import jsonschema
import pytest
from catalog.consumer import IncomingMessage, process_message
from catalog.db import Base as CatalogBase
from catalog.models import ProcessedEvent as CatalogProcessedEvent
from catalog.models import Product as CatalogProduct
from catalog.schemas import PriceChangedEvent
from confluent_kafka import Consumer, TopicPartition
from erp_sim.models import OutboxEvent, Product
from erp_sim.schemas import PriceChangedEvent as ErpPriceChangedEvent
from erp_sim.schemas import PriceChangedPayload
from erp_sim.service import change_price
from sqlalchemy import create_engine, delete, text
from sqlalchemy.engine import Engine
from sqlalchemy.orm import sessionmaker

pytestmark = pytest.mark.debezium

ERP_LIVE_URL = "postgresql+psycopg://price_sync:price_sync@localhost:5433/erp"
CATALOG_TEST_URL = "postgresql+psycopg://price_sync:price_sync@localhost:5433/catalog_test"
ADMIN_URL = "postgresql+psycopg://price_sync:price_sync@localhost:5433/postgres"
KAFKA_BOOTSTRAP = "localhost:9092"
TOPIC = "price-updates"
CONNECT_URL = "http://localhost:8083"
CONNECTOR_NAME = "erp-outbox-connector"
SCHEMA_PATH = Path(__file__).resolve().parents[3] / "contracts" / "price-changed.schema.json"


def _require_debezium() -> None:
    if os.getenv("RUN_DEBEZIUM") != "1":
        pytest.skip("debezium tests disabled; set RUN_DEBEZIUM=1")


def _ensure_catalog_test_db() -> None:
    admin = create_engine(ADMIN_URL, isolation_level="AUTOCOMMIT")
    try:
        with admin.connect() as conn:
            exists = conn.execute(
                text("SELECT 1 FROM pg_database WHERE datname = 'catalog_test'")
            ).scalar()
            if not exists:
                conn.execute(text("CREATE DATABASE catalog_test"))
    finally:
        admin.dispose()


@pytest.fixture(scope="module")
def erp_live_engine() -> Iterator[Engine]:
    _require_debezium()
    engine = create_engine(ERP_LIVE_URL)
    yield engine
    engine.dispose()


@pytest.fixture(scope="module")
def catalog_test_engine() -> Iterator[Engine]:
    _require_debezium()
    _ensure_catalog_test_db()
    engine = create_engine(CATALOG_TEST_URL)
    CatalogBase.metadata.create_all(engine)
    yield engine
    engine.dispose()


@pytest.fixture()
def temp_sku(erp_live_engine: Engine) -> Iterator[str]:
    sku = f"SKU-DBZ-{uuid4().hex[:8].upper()}"
    factory = sessionmaker(bind=erp_live_engine, expire_on_commit=False)
    with factory() as session:
        session.add(
            Product(
                id=sku,
                name="Тест Debezium",
                price=Decimal("1000.00"),
                currency="RUB",
                price_version=1,
            )
        )
        session.commit()
    try:
        yield sku
    finally:
        with factory() as session:
            session.execute(delete(OutboxEvent).where(OutboxEvent.aggregate_id == sku))
            session.execute(delete(Product).where(Product.id == sku))
            session.commit()


def _open_tail_consumer(topic: str = TOPIC) -> Consumer:
    consumer = Consumer(
        {
            "bootstrap.servers": KAFKA_BOOTSTRAP,
            "group.id": f"debezium-test-{uuid4()}",
            "enable.auto.commit": False,
        }
    )
    metadata = consumer.list_topics(topic, timeout=10)
    topic_meta = metadata.topics.get(topic)
    assert topic_meta is not None and topic_meta.error is None
    partitions = []
    for pid in sorted(topic_meta.partitions.keys()):
        _, high = consumer.get_watermark_offsets(TopicPartition(topic, pid), timeout=10)
        partitions.append(TopicPartition(topic, pid, max(0, high)))
    consumer.assign(partitions)
    return consumer


def _collect_events_until(
    consumer: Consumer,
    target_event_id: str,
    timeout: float = 20.0,
) -> tuple[dict[str, tuple[str, str, int, int]], tuple[str, str, int, int]]:
    deadline = time.monotonic() + timeout
    seen: dict[str, tuple[str, str, int, int]] = {}
    while time.monotonic() < deadline:
        msg = consumer.poll(0.2)
        if msg is None or msg.error() is not None:
            continue
        key = msg.key().decode("utf-8") if msg.key() is not None else ""
        value = msg.value().decode("utf-8") if msg.value() is not None else ""
        try:
            payload = json.loads(value)
        except json.JSONDecodeError:
            continue
        event_id = str(payload.get("eventId", ""))
        if event_id:
            record = (key, value, msg.partition(), msg.offset())
            seen[event_id] = record
            if event_id == target_event_id:
                return seen, record
    raise AssertionError(f"Событие {target_event_id} не появилось в Kafka за {timeout} с")


def test_debezium_publishes_contract_valid_event_and_catalog_consumes_it(
    erp_live_engine: Engine,
    catalog_test_engine: Engine,
    temp_sku: str,
):
    schema = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))
    erp_factory = sessionmaker(bind=erp_live_engine, expire_on_commit=False)
    catalog_factory = sessionmaker(bind=catalog_test_engine, expire_on_commit=False)

    with catalog_factory() as cat_session:
        cat_session.add(
            CatalogProduct(
                id=temp_sku,
                name="Тест Debezium",
                price=Decimal("1000.00"),
                currency="RUB",
                price_version=1,
            )
        )
        cat_session.commit()

    consumer = _open_tail_consumer()
    try:
        with erp_factory() as erp_session:
            result = change_price(
                session=erp_session,
                product_id=temp_sku,
                new_price=Decimal("1345.00"),
                expected_version=1,
                correlation_id=uuid4(),
            )

        _, (key, raw_value, partition, offset) = _collect_events_until(
            consumer, str(result.event_id)
        )
        assert key == temp_sku

        parsed = json.loads(raw_value)
        jsonschema.validate(instance=parsed, schema=schema)
        PriceChangedEvent.model_validate_json(raw_value)

        incoming = IncomingMessage(
            topic=TOPIC,
            partition=partition,
            kafka_offset=offset,
            key=key,
            value=raw_value,
        )
        first = process_message(catalog_factory, incoming, max_attempts=1, retry_delay=0.0)
        assert first.status == "applied"

        duplicate = process_message(catalog_factory, incoming, max_attempts=1, retry_delay=0.0)
        assert duplicate.status == "duplicate"

        with catalog_factory() as cat_session:
            product = cat_session.get(CatalogProduct, temp_sku)
            assert product is not None
            assert product.price == Decimal("1345.00")
            assert product.price_version == 2
    finally:
        consumer.close()
        with catalog_factory() as cat_session:
            cat_session.execute(
                delete(CatalogProcessedEvent).where(CatalogProcessedEvent.product_id == temp_sku)
            )
            cat_session.execute(delete(CatalogProduct).where(CatalogProduct.id == temp_sku))
            cat_session.commit()


def test_debezium_publishes_after_commit_and_skips_rollback(
    erp_live_engine: Engine,
    temp_sku: str,
):
    erp_factory = sessionmaker(bind=erp_live_engine, expire_on_commit=False)
    rolled_back_id = uuid4()
    consumer = _open_tail_consumer()
    try:
        with erp_factory() as rollback_session:
            event = ErpPriceChangedEvent(
                eventId=rolled_back_id,
                eventType="price.changed",
                schemaVersion=1,
                occurredAt=datetime.now(UTC),
                correlationId=uuid4(),
                source="erp-sim",
                payload=PriceChangedPayload(
                    productId=temp_sku,
                    priceVersion=2,
                    oldPrice="1000.00",
                    newPrice="1111.00",
                    currency="RUB",
                ),
            )
            rollback_session.add(
                OutboxEvent(
                    id=rolled_back_id,
                    aggregate_type="product",
                    aggregate_id=temp_sku,
                    event_type="price.changed",
                    payload=event.model_dump(mode="json"),
                    created_at=datetime.now(UTC),
                )
            )
            rollback_session.flush()
            rollback_session.rollback()

        with erp_factory() as commit_session:
            committed = change_price(
                session=commit_session,
                product_id=temp_sku,
                new_price=Decimal("1250.00"),
                expected_version=1,
                correlation_id=uuid4(),
            )

        seen, _ = _collect_events_until(consumer, str(committed.event_id))
        assert str(committed.event_id) in seen
        assert str(rolled_back_id) not in seen
    finally:
        consumer.close()


def test_debezium_recovers_after_connector_restart(
    erp_live_engine: Engine,
    temp_sku: str,
):
    req = Request(
        f"{CONNECT_URL}/connectors/{CONNECTOR_NAME}/restart?includeTasks=true",
        method="POST",
    )
    with urlopen(req, timeout=10) as resp:
        assert resp.status in (200, 202, 204)

    deadline = time.monotonic() + 30.0
    while time.monotonic() < deadline:
        with urlopen(f"{CONNECT_URL}/connectors/{CONNECTOR_NAME}/status", timeout=10) as resp:
            status_body = json.loads(resp.read().decode("utf-8"))
        tasks = status_body.get("tasks", [])
        if status_body.get("connector", {}).get("state") == "RUNNING" and all(
            t.get("state") == "RUNNING" for t in tasks
        ):
            break
        time.sleep(0.5)
    else:
        raise AssertionError("Коннектор не вернулся в RUNNING после перезапуска")

    schema = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))
    erp_factory = sessionmaker(bind=erp_live_engine, expire_on_commit=False)
    consumer = _open_tail_consumer()
    try:
        with erp_factory() as session:
            result = change_price(
                session=session,
                product_id=temp_sku,
                new_price=Decimal("1599.00"),
                expected_version=1,
                correlation_id=uuid4(),
            )
        _, (key, raw_value, _, _) = _collect_events_until(consumer, str(result.event_id))
        assert key == temp_sku
        parsed = json.loads(raw_value)
        assert UUID(parsed["eventId"]) == result.event_id
        jsonschema.validate(instance=parsed, schema=schema)
    finally:
        consumer.close()
