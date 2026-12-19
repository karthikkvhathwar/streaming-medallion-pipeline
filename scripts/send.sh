#!/bin/bash
# Sends a file to Kafka, one message per line:  ./scripts/send.sh data/day1.jsonl
set -e
cd "$(dirname "$0")/.."
docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server kafka:29092 --topic orders_raw < "$1"
echo "Sent $(grep -c '' "$1") messages from $1"
