#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

wait_un_nodes() {
  local expected="$1" status count
  for _ in {1..60}; do
    status="$(docker-compose exec -T cassandra-1 nodetool status 2>/dev/null || true)"
    count="$(awk '$1 == "UN" { n++ } END { print n+0 }' <<<"$status")"
    if [[ "$count" == "$expected" ]]; then
      return 0
    fi
    sleep 2
  done
  printf 'Expected %s Cassandra UN nodes; last status:\n%s\n' "$expected" "$status" >&2
  return 1
}

product_id="failover-$(date +%s)"
wait_un_nodes 3
docker-compose exec -T app python -m scripts.failover_probe prepare "$product_id"
docker-compose stop cassandra-2
trap 'docker-compose start cassandra-2 >/dev/null || true' EXIT
wait_un_nodes 2
docker-compose exec -T app python -m scripts.failover_probe ship "$product_id"

# With RF=3 and one node down, ONE and QUORUM reads still work; ALL cannot.
docker-compose exec -T app python - "$product_id" <<'PY'
import sys

from cassandra import ConsistencyLevel, OperationTimedOut, ReadTimeout, Unavailable
from cassandra.cluster import Cluster
from cassandra.query import SimpleStatement

product_id = sys.argv[1]
cluster = Cluster(["cassandra-1", "cassandra-3"], connect_timeout=10)
try:
    session = cluster.connect("warehouse")
    query = "SELECT total_on_hand FROM inventory_by_product WHERE product_id = %s"
    for level, name in ((ConsistencyLevel.ONE, "ONE"), (ConsistencyLevel.QUORUM, "QUORUM")):
        row = session.execute(
            SimpleStatement(query, consistency_level=level), (product_id,), timeout=10
        ).one()
        assert row and row.total_on_hand == 150, (name, row)
        print(f"PASS: {name} read returned on_hand=150")
    try:
        session.execute(
            SimpleStatement(query, consistency_level=ConsistencyLevel.ALL),
            (product_id,), timeout=10,
        ).one()
    except (Unavailable, ReadTimeout, OperationTimedOut) as exc:
        print(f"PASS: ALL read failed with one node down: {type(exc).__name__}")
    else:
        raise AssertionError("ALL unexpectedly succeeded with one Cassandra node down")
finally:
    cluster.shutdown()
PY

docker-compose start cassandra-2 >/dev/null
wait_un_nodes 3
trap - EXIT
echo "PASS: Cassandra node restored; ONE/QUORUM worked and ALL failed during outage"
