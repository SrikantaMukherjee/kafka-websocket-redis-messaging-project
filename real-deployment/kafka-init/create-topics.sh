#!/bin/bash
# create-topics.sh
# Waits for Kafka to be ready, then creates the chat.messages topic
# with 16 partitions (matching the murmur2 partition assignment in the gateway).

set -e

BOOTSTRAP="kafka:9092"
TOPIC="${KAFKA_TOPIC:-chat.messages}"
PARTITIONS="${KAFKA_NUM_PARTITIONS:-16}"
REPLICATION="${KAFKA_REPLICATION_FACTOR:-1}"
KAFKA_BIN="/opt/kafka/bin"

echo "[kafka-init] Waiting for Kafka broker at $BOOTSTRAP..."

# Poll until the broker is reachable
until $KAFKA_BIN/kafka-broker-api-versions.sh --bootstrap-server "$BOOTSTRAP" > /dev/null 2>&1; do
  echo "[kafka-init] Broker not ready yet — retrying in 3s..."
  sleep 3
done

echo "[kafka-init] Kafka broker is ready."

# Check if the topic already exists
if $KAFKA_BIN/kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --list | grep -q "^${TOPIC}$"; then
  echo "[kafka-init] Topic '$TOPIC' already exists — skipping creation."
else
  echo "[kafka-init] Creating topic '$TOPIC' with $PARTITIONS partitions, replication=$REPLICATION..."
  $KAFKA_BIN/kafka-topics.sh \
    --bootstrap-server "$BOOTSTRAP" \
    --create \
    --topic "$TOPIC" \
    --partitions "$PARTITIONS" \
    --replication-factor "$REPLICATION" \
    --config retention.ms=604800000 \
    --config segment.bytes=1073741824 \
    --config cleanup.policy=delete
  echo "[kafka-init] Topic '$TOPIC' created successfully."
fi

# Print topic description for confirmation
echo ""
echo "[kafka-init] Topic details:"
$KAFKA_BIN/kafka-topics.sh \
  --bootstrap-server "$BOOTSTRAP" \
  --describe \
  --topic "$TOPIC"

echo ""
echo "[kafka-init] Done."
