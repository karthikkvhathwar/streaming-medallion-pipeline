#!/bin/bash
# Rebuilds Silver from Bronze, with the rules that are running now:  ./scripts/replay.sh
set -e
cd "$(dirname "$0")/.."
FILE=$(mktemp)
./scripts/query.sh "TRUNCATE TABLE silver.orders_quarantine"
docker compose exec -T doris mysql -h 127.0.0.1 -P 9030 -u root -N --raw -e \
  "SELECT raw_message FROM bronze.orders_raw ORDER BY received_at, src_partition, src_offset" > "$FILE"
docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server kafka:29092 --topic orders_replay < "$FILE"
echo "Replayed $(grep -c '' "$FILE") messages from Bronze"
