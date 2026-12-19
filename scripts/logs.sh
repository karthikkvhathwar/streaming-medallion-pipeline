#!/bin/bash
# Shows what the pipeline did with each order (hides Kafka's own warnings)
cd "$(dirname "$0")/.."
docker compose logs pipeline --no-log-prefix | grep -E '^(INFO|Pipeline)' | sed 's/^INFO //'
