#!/usr/bin/env bash
set -euo pipefail

BOOTSTRAP="${KAFKA_BOOTSTRAP_SERVERS:-kafka:29092}"
TOPIC="${KAFKA_TOPIC_PRICE_UPDATES:-price-updates}"
PARTITIONS="${KAFKA_TOPIC_PARTITIONS:-3}"
REPLICATION_FACTOR="${KAFKA_TOPIC_REPLICATION_FACTOR:-1}"
RETENTION_MS="${KAFKA_TOPIC_RETENTION_MS:-604800000}"
CLEANUP_POLICY="${KAFKA_TOPIC_CLEANUP_POLICY:-delete}"

/opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server "$BOOTSTRAP" \
  --create \
  --if-not-exists \
  --topic "$TOPIC" \
  --partitions "$PARTITIONS" \
  --replication-factor "$REPLICATION_FACTOR" \
  --config "retention.ms=$RETENTION_MS" \
  --config "cleanup.policy=$CLEANUP_POLICY"

/opt/kafka/bin/kafka-configs.sh \
  --bootstrap-server "$BOOTSTRAP" \
  --alter \
  --entity-type topics \
  --entity-name "$TOPIC" \
  --add-config "retention.ms=$RETENTION_MS,cleanup.policy=$CLEANUP_POLICY"
