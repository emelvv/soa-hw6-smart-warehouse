"""Two-stage probe: receive 200, stop a node, then ship 50 at QUORUM."""

import argparse

from confluent_kafka import Producer

from app import config
from app.registry import Registry
from scripts.demo import get, wait_for_version
from scripts.produce import make_event, send


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("stage", choices=("prepare", "ship"))
    parser.add_argument("product_id")
    args = parser.parse_args()
    registry = Registry(config.SCHEMA_REGISTRY_URL)
    registry.register_all()
    producer = Producer({"bootstrap.servers": config.KAFKA_BOOTSTRAP, "enable.idempotence": True})
    if args.stage == "prepare":
        send(producer, registry, make_event("PRODUCT_RECEIVED", args.product_id, "A", 200, 1))
        state = wait_for_version(args.product_id, 1, timeout=90)
        assert state["total_on_hand"] == 200, state
        print("PREPARED: receive 200", args.product_id, state)
    else:
        before = get(f"/inventory/products/{args.product_id}")
        assert before["total_on_hand"] == 200 and before["last_version"] == 1, before
        send(producer, registry, make_event("PRODUCT_SHIPPED", args.product_id, "A", 50, 2))
        state = wait_for_version(args.product_id, 2, timeout=90)
        assert state["total_on_hand"] == 150, state
        assert get("/health")["status"] == "ok"
        print("PASS: ship 50 with cassandra-2 down", args.product_id, state)


if __name__ == "__main__":
    main()
