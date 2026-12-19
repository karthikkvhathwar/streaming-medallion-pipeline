#!/bin/bash
# Shows what the Silver layer did with each order (hides Kafka's own warnings)
cd "$(dirname "$0")/.."
docker compose logs silver-app --no-log-prefix | grep -E '^(INFO|Silver layer)' | sed 's/^INFO //'
