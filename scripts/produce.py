"""Example WMS producer: Avro + Schema Registry + product-keyed Kafka records."""

import argparse
import json
from datetime import datetime, timezone
from uuid import uuid4

from confluent_kafka import Producer

from app import config
from app.registry import Registry


def make_event(
    kind: str, product: str, zone: str, quantity: int, version: int,
    *, event_id: str | None = None, to_zone: str | None = None,
    order_id: str | None = None, supplier_id: str | None = None,
    occurred_at: str | None = None,
    items: list[dict] | None = None,
) -> dict:
    return {
        "event_id": event_id or str(uuid4()),
        "event_type": kind,
        "product_id": product,
        "zone_id": zone,
        "quantity": quantity,
        "version": version,
        "occurred_at": occurred_at or datetime.now(timezone.utc).isoformat(),
        "to_zone_id": to_zone,
        "order_id": order_id,
        "supplier_id": supplier_id,
        "items": items,
    }


def send(producer: Producer, registry: Registry, event: dict, received_schema: int = 2) -> None:
    if event["event_type"] == "PRODUCT_RECEIVED":
        schema_name = "received_v1" if received_schema == 1 else "received_v2"
        fields = {
            key: value for key, value in event.items()
            if key not in {"to_zone_id", "order_id", "items"}
            and (received_schema == 2 or key != "supplier_id")
        }
    else:
        schema_name = "warehouse_event"
        fields = {key: value for key, value in event.items() if key != "supplier_id"}
    errors = []
    producer.produce(
        config.KAFKA_TOPIC,
        key=event["product_id"].encode("utf-8"),
        value=registry.encode(schema_name, fields),
        on_delivery=lambda err, _msg: errors.append(str(err)) if err else None,
    )
    if producer.flush(10) or errors:
        raise RuntimeError(f"Kafka delivery failed: {errors}")


def main():
    parser = argparse.ArgumentParser(description="Publish one WMS event")
    parser.add_argument("event_type")
    parser.add_argument("product_id")
    parser.add_argument("zone_id")
    parser.add_argument("quantity", type=int)
    parser.add_argument("version", type=int)
    parser.add_argument("--event-id")
    parser.add_argument("--to-zone")
    parser.add_argument("--order-id")
    parser.add_argument("--supplier-id")
    parser.add_argument("--items-json", help="JSON array for multi-item order events")
    parser.add_argument("--received-schema", type=int, choices=(1, 2), default=2)
    args = parser.parse_args()
    event = make_event(
        args.event_type, args.product_id, args.zone_id, args.quantity, args.version,
        event_id=args.event_id, to_zone=args.to_zone, order_id=args.order_id,
        supplier_id=args.supplier_id,
        items=json.loads(args.items_json) if args.items_json else None,
    )
    registry = Registry(config.SCHEMA_REGISTRY_URL)
    registry.register_all()
    producer = Producer({
        "bootstrap.servers": config.KAFKA_BOOTSTRAP,
        "enable.idempotence": True,
        "acks": "all",
    })
    send(producer, registry, event, received_schema=args.received_schema)
    print(json.dumps(event, ensure_ascii=False, sort_keys=True))


if __name__ == "__main__":
    main()
