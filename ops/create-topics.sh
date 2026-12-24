#!/bin/bash
set -euo pipefail

topics=/opt/kafka/bin/kafka-topics.sh
for topic in "$TRANSACTIONS_TOPIC" transactions.replay.v1; do
  "$topics" --bootstrap-server "$KAFKA_BOOTSTRAP" --create --if-not-exists \
    --topic "$topic" --partitions "$KAFKA_PARTITIONS" --replication-factor 1 \
    --config retention.ms=604800000 --config message.timestamp.type=LogAppendTime
done
"$topics" --bootstrap-server "$KAFKA_BOOTSTRAP" --create --if-not-exists \
  --topic "$PROGRESS_TOPIC" --partitions 1 --replication-factor 1 --config cleanup.policy=compact
