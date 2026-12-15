import logging
import os
import socket
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Literal
from uuid import UUID

from confluent_kafka import Consumer, TopicPartition
from pydantic import ValidationError
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.orm import sessionmaker

from catalog.config import settings
from catalog.db import SessionLocal, init_db
from catalog.models import FailedEvent
from catalog.schemas import PriceChangedEvent
from catalog.service import InvalidMessageError, ProductNotFoundError, process_event

logger = logging.getLogger(__name__)
ERROR_LIMIT = 2000


class SeekBackError(RuntimeError):
    pass


@dataclass(frozen=True)
class IncomingMessage:
    topic: str
    partition: int
    kafka_offset: int
    key: str | None
    value: str


@dataclass(frozen=True)
class ProcessMessageResult:
    event_id: UUID | None
    status: Literal["applied", "duplicate", "stale", "failed"]


def record_failed_event(
    session_factory: sessionmaker,
    incoming: IncomingMessage,
    event_id: UUID | None,
    product_id: str | None,
    payload: dict | None,
    error: str,
    attempts: int,
) -> None:
    with session_factory() as session:
        statement = (
            insert(FailedEvent)
            .values(
                event_id=event_id,
                product_id=product_id,
                payload=payload,
                raw_value=incoming.value,
                error=error[:ERROR_LIMIT],
                attempts=attempts,
                topic=incoming.topic,
                partition_no=incoming.partition,
                kafka_offset=incoming.kafka_offset,
                failed_at=datetime.now(UTC),
            )
            .on_conflict_do_nothing(constraint="uq_failed_events_position")
        )
        session.execute(statement)
        session.commit()


def _process_with_session(
    session_factory: sessionmaker,
    event: PriceChangedEvent,
    message_key: str,
):
    with session_factory() as session:
        return process_event(session, event, message_key)


def _record_failure(
    session_factory: sessionmaker,
    incoming: IncomingMessage,
    event: PriceChangedEvent | None,
    error: Exception,
    attempts: int,
) -> ProcessMessageResult:
    record_failed_event(
        session_factory=session_factory,
        incoming=incoming,
        event_id=event.eventId if event is not None else None,
        product_id=event.payload.productId if event is not None else None,
        payload=event.model_dump(mode="json") if event is not None else None,
        error=str(error),
        attempts=attempts,
    )
    logger.warning(
        "event at %s/%d/%d failed permanently: %s",
        incoming.topic,
        incoming.partition,
        incoming.kafka_offset,
        error,
    )
    return ProcessMessageResult(
        event_id=event.eventId if event is not None else None,
        status="failed",
    )


def process_message(
    session_factory: sessionmaker,
    incoming: IncomingMessage,
    max_attempts: int,
    retry_delay: float,
) -> ProcessMessageResult:
    max_attempts = max(1, max_attempts)
    try:
        event = PriceChangedEvent.model_validate_json(incoming.value)
    except ValidationError as error:
        return _record_failure(session_factory, incoming, None, error, attempts=1)

    try:
        result = _process_with_session(session_factory, event, incoming.key or "")
        return ProcessMessageResult(event_id=result.event_id, status=result.status)
    except (InvalidMessageError, ProductNotFoundError) as error:
        return _record_failure(session_factory, incoming, event, error, attempts=1)
    except Exception as error:
        last_error = error

    for _attempt in range(2, max_attempts + 1):
        time.sleep(retry_delay)
        try:
            result = _process_with_session(session_factory, event, incoming.key or "")
            return ProcessMessageResult(event_id=result.event_id, status=result.status)
        except (InvalidMessageError, ProductNotFoundError) as permanent:
            return _record_failure(session_factory, incoming, event, permanent, attempts=1)
        except Exception as retry_error:
            last_error = retry_error

    raise last_error


def _is_partition_assigned(consumer, topic: str, partition: int) -> bool:
    assignment_fn = getattr(consumer, "assignment", None)
    if not callable(assignment_fn):
        return True
    try:
        assigned = assignment_fn()
    except Exception:
        return True
    if assigned is None:
        return True
    return any(tp.topic == topic and tp.partition == partition for tp in assigned)


def _seek_back(
    consumer,
    incoming: IncomingMessage,
    delay: float,
    max_attempts: int | None = None,
) -> bool:
    attempts = settings.consumer_seek_max_attempts if max_attempts is None else max(1, max_attempts)
    topic_partition = TopicPartition(incoming.topic, incoming.partition, incoming.kafka_offset)
    for attempt in range(1, attempts + 1):
        if not _is_partition_assigned(consumer, incoming.topic, incoming.partition):
            logger.warning(
                "partition %s/%d is no longer assigned; skipping seek_back",
                incoming.topic,
                incoming.partition,
            )
            return False
        try:
            consumer.seek(topic_partition)
            return True
        except Exception:
            if not _is_partition_assigned(consumer, incoming.topic, incoming.partition):
                logger.warning(
                    "partition %s/%d lost assignment during seek_back",
                    incoming.topic,
                    incoming.partition,
                )
                return False
            logger.exception(
                "seek failed for %s/%d/%d (attempt %d/%d)",
                incoming.topic,
                incoming.partition,
                incoming.kafka_offset,
                attempt,
                attempts,
            )
            if attempt < attempts:
                time.sleep(delay)
    logger.error(
        "exhausted %d seek attempts for %s/%d/%d",
        attempts,
        incoming.topic,
        incoming.partition,
        incoming.kafka_offset,
    )
    return False


def consume_once(
    consumer,
    session_factory: sessionmaker,
    timeout: float = 1.0,
    max_attempts: int | None = None,
    retry_delay: float | None = None,
) -> ProcessMessageResult | None:
    attempts = settings.consumer_max_attempts if max_attempts is None else max_attempts
    delay = settings.consumer_retry_delay_seconds if retry_delay is None else retry_delay

    message = consumer.poll(timeout)
    if message is None:
        return None
    if message.error() is not None:
        logger.warning("consumer error: %s", message.error())
        return None

    key_bytes = message.key()
    incoming = IncomingMessage(
        topic=message.topic(),
        partition=message.partition(),
        kafka_offset=message.offset(),
        key=key_bytes.decode("utf-8", errors="replace") if key_bytes is not None else None,
        value=(message.value() or b"").decode("utf-8", errors="replace"),
    )

    try:
        result = process_message(
            session_factory,
            incoming,
            max_attempts=attempts,
            retry_delay=delay,
        )
        consumer.commit(message=message, asynchronous=False)
    except Exception as exc:
        logger.exception(
            "failed to process or commit %s/%d/%d; offset not committed",
            incoming.topic,
            incoming.partition,
            incoming.kafka_offset,
        )
        time.sleep(delay)
        if not _seek_back(consumer, incoming, delay):
            if _is_partition_assigned(consumer, incoming.topic, incoming.partition):
                raise SeekBackError(
                    f"failed to seek back to {incoming.topic}/{incoming.partition}/"
                    f"{incoming.kafka_offset}"
                ) from exc
        return None

    return result


def _on_assign(_consumer: Consumer, partitions: list[TopicPartition]) -> None:
    assigned = [(tp.topic, tp.partition, tp.offset) for tp in partitions]
    logger.info("consumer partitions assigned: %s", assigned)


def _on_revoke(_consumer: Consumer, partitions: list[TopicPartition]) -> None:
    revoked = [(tp.topic, tp.partition) for tp in partitions]
    logger.info("consumer partitions revoked: %s", revoked)


def create_consumer() -> Consumer:
    client_id = f"{settings.kafka_consumer_group}-{socket.gethostname()}-{os.getpid()}"
    consumer = Consumer(
        {
            "bootstrap.servers": settings.kafka_bootstrap_servers,
            "group.id": settings.kafka_consumer_group,
            "client.id": client_id,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
        }
    )
    try:
        consumer.subscribe(
            [settings.kafka_topic_price_updates],
            on_assign=_on_assign,
            on_revoke=_on_revoke,
        )
    except TypeError:
        consumer.subscribe([settings.kafka_topic_price_updates])
    return consumer


def run_forever(consumer_factory: Callable[[], Consumer], session_factory: sessionmaker) -> None:
    consumer = consumer_factory()
    last_progress = time.monotonic()
    try:
        while True:
            try:
                result = consume_once(
                    consumer,
                    session_factory,
                    timeout=settings.consumer_poll_timeout_seconds,
                )
            except SeekBackError:
                logger.exception("seek_back failed while partition assigned; recreating consumer")
                consumer.close()
                consumer = consumer_factory()
                last_progress = time.monotonic()
                time.sleep(settings.consumer_retry_delay_seconds)
                continue
            except Exception:
                logger.exception("consumer loop error; retrying")
                time.sleep(settings.consumer_retry_delay_seconds)
                result = None
            if result is not None:
                last_progress = time.monotonic()
            if time.monotonic() - last_progress < settings.consumer_stall_timeout_seconds:
                continue
            logger.warning("consumer stalled; recreating consumer")
            consumer.close()
            consumer = consumer_factory()
            last_progress = time.monotonic()
    except KeyboardInterrupt:
        logger.info("consumer stopped")
    finally:
        consumer.close()


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    init_db()
    logger.info(
        "catalog consumer started: topic=%s group=%s",
        settings.kafka_topic_price_updates,
        settings.kafka_consumer_group,
    )
    run_forever(create_consumer, SessionLocal)


if __name__ == "__main__":
    main()
