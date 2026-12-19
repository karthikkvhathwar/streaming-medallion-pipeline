#!/bin/bash
# Runs SQL in Doris:  ./scripts/query.sh "SELECT * FROM silver.orders"
set -e
cd "$(dirname "$0")/.."
docker compose exec -T doris mysql -h 127.0.0.1 -P 9030 -u root -t -e "$1"
