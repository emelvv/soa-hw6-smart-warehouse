"""Queue enough warehouse events to show the lag alert when the consumer is stopped."""

from uuid import uuid4

from confluent_kafka import Producer

from app import config
from app.registry import Registry
from scripts.produce import make_event, send


def main():
    registry = Registry(config.SCHEMA_REGISTRY_URL)
    registry.register_all()
    producer = Producer({
        "bootstrap.servers": config.KAFKA_BOOTSTRAP,
        "enable.idempotence": True, "acks": "all",
    })
    product = f"lag-demo-{uuid4().hex[:8]}"
    for version in range(1, 111):
        send(producer, registry, make_event("PRODUCT_RECEIVED", product, "A", 1, version))
    print(f"Published 110 events for {product}. After recovery, stock should be 110.")


if __name__ == "__main__":
    main()
