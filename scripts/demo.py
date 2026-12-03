"""End-to-end exercise of all eight commands, Avro versions and the DLQ."""

import base64
import json
import time
from uuid import uuid4

import requests
from confluent_kafka import Consumer, Producer
from prometheus_client.parser import text_string_to_metric_families

from app import config
from app.registry import Registry
from scripts.produce import make_event, send


API = "http://localhost:8080"


def get(path: str):
    response = requests.get(API + path, timeout=5)
    response.raise_for_status()
    return response.json()


def wait_for_version(product: str, version: int, timeout: float = 45) -> dict:
    until = time.monotonic() + timeout
    while time.monotonic() < until:
        state = get(f"/inventory/products/{product}")
        if state["last_version"] >= version:
            return state
        time.sleep(0.3)
    raise AssertionError(f"product {product} did not reach version {version}")


def wait_for_dlq(event_id: str, timeout: float = 45) -> dict:
    consumer = Consumer({
        "bootstrap.servers": config.KAFKA_BOOTSTRAP,
        "group.id": f"warehouse-demo-dlq-{uuid4()}",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    consumer.subscribe([config.KAFKA_DLQ_TOPIC])
    try:
        until = time.monotonic() + timeout
        while time.monotonic() < until:
            msg = consumer.poll(1)
            if msg is None or msg.error():
                continue
            item = json.loads(msg.value())
            if (item.get("original_event") or {}).get("event_id") == event_id:
                return item
    finally:
        consumer.close()
    raise AssertionError("invalid event did not reach DLQ")


def processed_count(event_type: str, result: str) -> float:
    response = requests.get(API + "/metrics", timeout=5)
    response.raise_for_status()
    for family in text_string_to_metric_families(response.text):
        for sample in family.samples:
            if (sample.name == "events_processed_total"
                    and sample.labels.get("event_type") == event_type
                    and sample.labels.get("result") == result):
                return sample.value
    return 0


def main():
    until = time.monotonic() + 120
    while time.monotonic() < until:
        try:
            if requests.get(API + "/health", timeout=2).status_code == 200:
                break
        except requests.RequestException:
            pass
        time.sleep(1)
    else:
        raise AssertionError("service did not become healthy")

    suffix = uuid4().hex[:8]
    product = f"demo-{suffix}"
    product_v2 = f"supplier-{suffix}"
    order_id = f"order-{suffix}"
    registry = Registry(config.SCHEMA_REGISTRY_URL)
    ids = registry.register_all()
    assert ids["received_v1"] != ids["received_v2"]
    producer = Producer({
        "bootstrap.servers": config.KAFKA_BOOTSTRAP,
        "enable.idempotence": True, "acks": "all",
    })
    events = [
        make_event("PRODUCT_RECEIVED", product, "A", 100, 1),
        make_event("PRODUCT_RESERVED", product, "A", 30, 2),
        make_event("PRODUCT_MOVED", product, "A", 20, 3, to_zone="B"),
        make_event("PRODUCT_SHIPPED", product, "A", 10, 4),
        make_event("ORDER_CREATED", product, "A", 15, 5, order_id=order_id),
        make_event("ORDER_COMPLETED", product, "A", 15, 6, order_id=order_id),
        make_event("PRODUCT_RELEASED", product, "A", 10, 7),
        make_event("INVENTORY_COUNTED", product, "A", 70, 8),
    ]
    for index, event in enumerate(events):
        send(producer, registry, event, received_schema=1 if index == 0 else 2)
        current = wait_for_version(product, index + 1)
        if index == 5:
            # Exact six-step core example from the assignment.
            assert (current["total_on_hand"], current["total_reserved"]) == (75, 30), current
        print(f"{index + 1}. {event['event_type']}: applied")

    state = get(f"/inventory/products/{product}")
    assert (state["total_on_hand"], state["total_reserved"], state["available"]) == (110, 20, 90), state
    zones = {z["zone_id"]: z for z in state["zones"]}
    assert (zones["A"]["on_hand"], zones["A"]["reserved"], zones["A"]["available"]) == (90, 20, 70), zones
    assert (zones["B"]["on_hand"], zones["B"]["reserved"]) == (20, 0), zones
    assert get(f"/orders/{order_id}")["status"] == "COMPLETED"
    zone_a = {z["product_id"]: z for z in get("/inventory/zones/A")["products"]}
    zone_b = {z["product_id"]: z for z in get("/inventory/zones/B")["products"]}
    assert zone_a[product]["on_hand"] == zones["A"]["on_hand"]
    assert zone_a[product]["reserved"] == zones["A"]["reserved"]
    assert zone_b[product]["on_hand"] == zones["B"]["on_hand"]
    assert zone_b[product]["reserved"] == zones["B"]["reserved"]
    history = get(f"/inventory/history/{product}")["events"]
    assert len([h for h in history if h["status"] == "applied"]) == 8, history
    assert next(h for h in history if h["version"] == 1)["supplier_id"] is None

    # A real two-position order spans two products and one logged batch.
    item_a, item_b = f"multi-a-{suffix}", f"multi-b-{suffix}"
    multi_order_id = f"multi-order-{suffix}"
    send(producer, registry, make_event("PRODUCT_RECEIVED", item_a, "A", 100, 1))
    send(producer, registry, make_event("PRODUCT_RECEIVED", item_b, "B", 100, 1))
    wait_for_version(item_a, 1)
    wait_for_version(item_b, 1)
    items_created = [
        {"product_id": item_a, "zone_id": "A", "quantity": 10, "version": 2},
        {"product_id": item_b, "zone_id": "B", "quantity": 20, "version": 2},
    ]
    send(producer, registry, make_event(
        "ORDER_CREATED", item_a, "A", 10, 2,
        order_id=multi_order_id, items=items_created,
    ))
    wait_for_version(item_a, 2)
    wait_for_version(item_b, 2)
    multi_created = get(f"/orders/{multi_order_id}")
    assert multi_created["status"] == "CREATED" and len(multi_created["items"]) == 2
    assert get(f"/inventory/products/{item_a}")["total_reserved"] == 10
    assert get(f"/inventory/products/{item_b}")["total_reserved"] == 20
    items_completed = [{**item, "version": 3} for item in items_created]
    send(producer, registry, make_event(
        "ORDER_COMPLETED", item_a, "A", 10, 3,
        order_id=multi_order_id, items=items_completed,
    ))
    wait_for_version(item_a, 3)
    wait_for_version(item_b, 3)
    assert get(f"/orders/{multi_order_id}")["status"] == "COMPLETED"
    assert get(f"/inventory/products/{item_a}")["total_on_hand"] == 90
    assert get(f"/inventory/products/{item_b}")["total_on_hand"] == 80

    # Same event_id is deduplicated, rather than merely rejected as an old version.
    duplicates_before = processed_count("PRODUCT_RECEIVED", "duplicate")
    history_before_duplicate = get(f"/inventory/history/{product}")["events"]
    send(producer, registry, events[0], received_schema=1)
    until = time.monotonic() + 30
    while time.monotonic() < until:
        if processed_count("PRODUCT_RECEIVED", "duplicate") > duplicates_before:
            break
        time.sleep(0.3)
    else:
        raise AssertionError("repeated event_id was not deduplicated")
    assert get(f"/inventory/products/{product}") == state
    assert get(f"/inventory/history/{product}")["events"] == history_before_duplicate
    # Separate explicit out-of-order sequence from the assignment:
    # receive 100 at 12:00, ship 20 at 12:05, delayed receive 50 at 12:02.
    out_of_order_product = f"late-{suffix}"
    first = make_event(
        "PRODUCT_RECEIVED", out_of_order_product, "A", 100, 1,
        occurred_at="2026-11-25T12:00:00Z",
    )
    shipped = make_event(
        "PRODUCT_SHIPPED", out_of_order_product, "A", 20, 2,
        occurred_at="2026-11-25T12:05:00Z",
    )
    old = make_event(
        "PRODUCT_RECEIVED", out_of_order_product, "A", 50, 1,
        occurred_at="2026-11-25T12:02:00Z",
    )
    send(producer, registry, first, received_schema=1)
    wait_for_version(out_of_order_product, 1)
    send(producer, registry, shipped)
    wait_for_version(out_of_order_product, 2)
    send(producer, registry, old, received_schema=2)
    until = time.monotonic() + 30
    while time.monotonic() < until:
        history = get(f"/inventory/history/{out_of_order_product}")["events"]
        if any(h["event_id"] == old["event_id"] and h["status"] == "ignored_old" for h in history):
            break
        time.sleep(0.3)
    else:
        raise AssertionError("old event was not ignored")
    assert get(f"/inventory/products/{out_of_order_product}")["total_on_hand"] == 80

    # Both schema IDs are carried in the same topic; V2's new field is persisted.
    received_v2 = make_event(
        "PRODUCT_RECEIVED", product_v2, "A", 7, 1, supplier_id="supplier-42"
    )
    send(producer, registry, received_v2, received_schema=2)
    wait_for_version(product_v2, 1)
    v2_history = get(f"/inventory/history/{product_v2}")["events"]
    assert v2_history[0]["supplier_id"] == "supplier-42", v2_history

    invalid = make_event("PRODUCT_SHIPPED", product, "A", -5, 9)
    send(producer, registry, invalid)
    dlq = wait_for_dlq(invalid["event_id"])
    assert dlq["code"] == "BAD_QUANTITY", dlq
    assert dlq["original_event"] == invalid, dlq
    assert dlq["reason"] and dlq["failed_at"], dlq
    assert dlq["source_topic"] == config.KAFKA_TOPIC, dlq
    assert 0 <= dlq["source_partition"] < 3 and dlq["source_offset"] >= 0, dlq
    assert registry.decode(base64.b64decode(dlq["original_payload_base64"], validate=True)) == invalid
    assert get(f"/inventory/products/{product}")["last_version"] == 8
    valid_after_dlq = make_event("PRODUCT_SHIPPED", product, "A", 5, 9)
    send(producer, registry, valid_after_dlq)
    after_dlq = wait_for_version(product, 9)
    assert after_dlq["total_on_hand"] == 105, after_dlq
    print(json.dumps({
        "status": "PASS", "product": product, "order_id": order_id,
        "multi_order_id": multi_order_id,
        "schema_ids": ids, "final_state": state,
        "v2_supplier_id": v2_history[0]["supplier_id"],
        "dlq_code": dlq["code"], "valid_after_dlq": after_dlq,
    }, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
