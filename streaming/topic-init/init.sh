
#!/usr/bin/env bash

set -euo pipefail

BROKER="${KAFKA_BROKERS:-redpanda:9092}"

PARTITIONS="${TOPIC_PARTITIONS:-3}"
REPLICAS="${TOPIC_REPLICAS:-1}"
RETENTION_MS="${TOPIC_RETENTION_MS:-86400000}"         # 24 hour retention
RETENTION_BYTES="${TOPIC_RETENTION_BYTES:-50000000}"   # 50 MB per partition
SEGMENT_BYTES="${TOPIC_SEGMENT_BYTES:-10000000}"       # Target log segment size

TOPICS=(
    "agents.telemetry"
    "agents.health"
    "agents.events"
    "agents.requests"
    "agents.responses"
)

echo "[INIT] Configuring Redpanda cluster..."

rpk cluster config set auto_create_topics_enabled false \
    -X brokers="$BROKER" \
    -X admin.hosts=redpanda:9644

for topic in "${TOPICS[@]}"; do

    echo "[INIT] Creating topic: $topic"

    rpk topic create "$topic" \
        --if-not-exists \
        --partitions "$PARTITIONS" \
        --replicas "$REPLICAS" \
        -X brokers="$BROKER"

    echo "[INIT] Applying topic configuration: $topic"

    rpk topic alter-config "$topic" \
        --set "cleanup.policy=delete" \
        --set "retention.ms=$RETENTION_MS" \
        --set "retention.bytes=$RETENTION_BYTES" \
        --set "segment.bytes=$SEGMENT_BYTES" \
        -X brokers="$BROKER"

done

echo "[INIT] Topic initialization complete."

rpk topic list -X brokers="$BROKER"
