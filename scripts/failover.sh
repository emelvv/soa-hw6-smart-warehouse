#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
product_id="failover-$(date +%s)"
docker-compose exec -T app python -m scripts.failover_probe prepare "$product_id"
docker-compose stop cassandra-2
trap 'docker-compose start cassandra-2 >/dev/null' EXIT
docker-compose exec -T app python -m scripts.failover_probe ship "$product_id"
echo "PASS: Cassandra node restored on script exit"
