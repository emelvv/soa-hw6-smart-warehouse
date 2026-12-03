"""Deterministic warehouse transitions. No network or database code lives here."""

from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import datetime
from typing import Any
from uuid import UUID


EVENT_TYPES = {
    "PRODUCT_RECEIVED", "PRODUCT_SHIPPED", "PRODUCT_MOVED", "PRODUCT_RESERVED",
    "PRODUCT_RELEASED", "INVENTORY_COUNTED", "ORDER_CREATED", "ORDER_COMPLETED",
}


class RejectedEvent(ValueError):
    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code


@dataclass(frozen=True)
class Zone:
    on_hand: int = 0
    reserved: int = 0
    last_version: int = 0

    @property
    def available(self) -> int:
        return self.on_hand - self.reserved


@dataclass(frozen=True)
class Product:
    on_hand: int = 0
    reserved: int = 0
    last_version: int = 0


@dataclass(frozen=True)
class Order:
    order_id: str
    product_id: str
    zone_id: str
    quantity: int
    status: str


@dataclass(frozen=True)
class Change:
    product: Product
    zones: dict[str, Zone]
    order: Order | None


def validate(event: dict[str, Any]) -> None:
    try:
        UUID(str(event["event_id"]))
    except (KeyError, ValueError, TypeError) as exc:
        raise RejectedEvent("BAD_EVENT_ID", "event_id must be a UUID") from exc
    kind = event.get("event_type")
    if kind not in EVENT_TYPES:
        raise RejectedEvent("UNKNOWN_EVENT_TYPE", f"unsupported event_type: {kind}")
    if not isinstance(event.get("product_id"), str) or not event["product_id"].strip():
        raise RejectedEvent("BAD_PRODUCT", "product_id is required")
    if not isinstance(event.get("zone_id"), str) or not event["zone_id"].strip():
        raise RejectedEvent("BAD_ZONE", "zone_id is required")
    quantity = event.get("quantity")
    if isinstance(quantity, bool) or not isinstance(quantity, int):
        raise RejectedEvent("BAD_QUANTITY", "quantity must be an integer")
    if quantity < 0 or (quantity == 0 and kind != "INVENTORY_COUNTED"):
        raise RejectedEvent("BAD_QUANTITY", "quantity must be positive except zero inventory count")
    version = event.get("version")
    if isinstance(version, bool) or not isinstance(version, int) or version < 1:
        raise RejectedEvent("BAD_VERSION", "version must be a positive integer")
    try:
        datetime.fromisoformat(str(event["occurred_at"]).replace("Z", "+00:00"))
    except (KeyError, ValueError, TypeError) as exc:
        raise RejectedEvent("BAD_TIMESTAMP", "occurred_at must be an ISO-8601 timestamp") from exc
    if kind == "PRODUCT_MOVED":
        target = event.get("to_zone_id")
        if not isinstance(target, str) or not target.strip() or target == event["zone_id"]:
            raise RejectedEvent("BAD_TARGET_ZONE", "to_zone_id must differ from zone_id")
    if kind in {"ORDER_CREATED", "ORDER_COMPLETED"} and not event.get("order_id"):
        raise RejectedEvent("BAD_ORDER_ID", "order_id is required")
    if event.get("items") is not None:
        if kind not in {"ORDER_CREATED", "ORDER_COMPLETED"}:
            raise RejectedEvent("BAD_ITEMS", "items are only valid for order events")
        items = event["items"]
        if not isinstance(items, list) or not items:
            raise RejectedEvent("BAD_ITEMS", "items must be a nonempty list")
        products = set()
        for item in items:
            if not isinstance(item, dict) or not item.get("product_id") or not item.get("zone_id"):
                raise RejectedEvent("BAD_ITEMS", "each item needs product_id and zone_id")
            if isinstance(item.get("quantity"), bool) or not isinstance(item.get("quantity"), int) or item["quantity"] <= 0:
                raise RejectedEvent("BAD_ITEMS", "each item needs positive quantity")
            if item["product_id"] in products:
                raise RejectedEvent("BAD_ITEMS", "product_id must be unique within an order")
            products.add(item["product_id"])
            if item.get("version") is not None and (
                isinstance(item["version"], bool) or not isinstance(item["version"], int) or item["version"] < 1
            ):
                raise RejectedEvent("BAD_ITEMS", "item version must be positive")
        first = items[0]
        if (first["product_id"], first["zone_id"], first["quantity"]) != (
            event["product_id"], event["zone_id"], event["quantity"]
        ):
            raise RejectedEvent("BAD_ITEMS", "top-level product/zone/quantity must match first item")


def transition(
    event: dict[str, Any], product: Product, zones: dict[str, Zone], order: Order | None = None
) -> Change:
    """Return the next state; the caller persists it in one logged batch."""
    validate(event)
    kind = event["event_type"]
    qty = event["quantity"]
    version = event["version"]
    src_id = event["zone_id"]
    updated = dict(zones)
    src = updated.get(src_id, Zone())
    next_order = order

    if kind == "PRODUCT_RECEIVED":
        src = replace(src, on_hand=src.on_hand + qty)
    elif kind == "PRODUCT_SHIPPED":
        if src.available < qty:
            raise RejectedEvent("INSUFFICIENT_AVAILABLE", "shipment exceeds available stock")
        src = replace(src, on_hand=src.on_hand - qty)
    elif kind == "PRODUCT_MOVED":
        if src.available < qty:
            raise RejectedEvent("INSUFFICIENT_AVAILABLE", "move exceeds available stock")
        dst_id = event["to_zone_id"]
        dst = updated.get(dst_id, Zone())
        updated[dst_id] = replace(dst, on_hand=dst.on_hand + qty, last_version=version)
        src = replace(src, on_hand=src.on_hand - qty)
    elif kind == "PRODUCT_RESERVED":
        if src.available < qty:
            raise RejectedEvent("INSUFFICIENT_AVAILABLE", "reservation exceeds available stock")
        src = replace(src, reserved=src.reserved + qty)
    elif kind == "PRODUCT_RELEASED":
        if event.get("order_id"):
            if not order or order.status != "CREATED" or order.order_id != event["order_id"]:
                raise RejectedEvent("ORDER_NOT_CREATED", "order is not in CREATED status")
            if order.quantity != qty or order.zone_id != src_id or order.product_id != event["product_id"]:
                raise RejectedEvent("ORDER_MISMATCH", "release does not match the order")
            next_order = replace(order, status="RELEASED")
        if src.reserved < qty:
            raise RejectedEvent("INSUFFICIENT_RESERVED", "release exceeds reserved stock")
        src = replace(src, reserved=src.reserved - qty)
    elif kind == "INVENTORY_COUNTED":
        # A count reports the free stock in this zone. Reservations remain
        # committed, so physical stock is counted availability plus reserve.
        src = replace(src, on_hand=qty + src.reserved)
    elif kind == "ORDER_CREATED":
        if order is not None:
            raise RejectedEvent("ORDER_EXISTS", "order_id already exists")
        if src.available < qty:
            raise RejectedEvent("INSUFFICIENT_AVAILABLE", "order exceeds available stock")
        src = replace(src, reserved=src.reserved + qty)
        next_order = Order(event["order_id"], event["product_id"], src_id, qty, "CREATED")
    elif kind == "ORDER_COMPLETED":
        if not order or order.status != "CREATED" or order.order_id != event["order_id"]:
            raise RejectedEvent("ORDER_NOT_CREATED", "order is not in CREATED status")
        if order.quantity != qty or order.zone_id != src_id or order.product_id != event["product_id"]:
            raise RejectedEvent("ORDER_MISMATCH", "completion does not match the order")
        if src.reserved < qty or src.on_hand < qty:
            raise RejectedEvent("INCONSISTENT_STOCK", "reserved order cannot be shipped")
        src = replace(src, on_hand=src.on_hand - qty, reserved=src.reserved - qty)
        next_order = replace(order, status="COMPLETED")

    updated[src_id] = replace(src, last_version=version)
    before_on_hand = sum(z.on_hand for z in zones.values())
    before_reserved = sum(z.reserved for z in zones.values())
    after_on_hand = sum(z.on_hand for z in updated.values())
    after_reserved = sum(z.reserved for z in updated.values())
    next_product = Product(
        on_hand=product.on_hand + after_on_hand - before_on_hand,
        reserved=product.reserved + after_reserved - before_reserved,
        last_version=version,
    )
    if next_product.on_hand < next_product.reserved or next_product.reserved < 0:
        raise RejectedEvent("INCONSISTENT_STOCK", "aggregate stock invariant violated")
    return Change(next_product, updated, next_order)
