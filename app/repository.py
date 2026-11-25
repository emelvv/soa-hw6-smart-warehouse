"""Cassandra projections and idempotent event application."""

import json
from datetime import datetime, timezone
from uuid import UUID, uuid1

from cassandra import ConsistencyLevel
from cassandra.cluster import Cluster
from cassandra.query import BatchStatement, BatchType

from app.domain import Order, Product, RejectedEvent, Zone, transition


class WarehouseRepository:
    def __init__(self, hosts: list[str]):
        self.cluster = Cluster(hosts, connect_timeout=10)
        self.session = self.cluster.connect("warehouse", wait_for_all_pools=True)
        self.session.default_timeout = 10
        self.q_product = self._read("SELECT * FROM inventory_by_product WHERE product_id = ?")
        self.q_zone = self._read(
            "SELECT * FROM inventory_by_product_zone WHERE product_id = ? AND zone_id = ?"
        )
        self.q_zones = self._read("SELECT * FROM inventory_by_product_zone WHERE product_id = ?")
        self.q_order = self._read("SELECT * FROM orders_by_id WHERE order_id = ?")
        self.q_seen = self._read(
            "SELECT status FROM processed_events_by_product WHERE product_id = ? AND event_id = ?"
        )
        self.q_history = self._read(
            "SELECT * FROM event_history_by_product WHERE product_id = ? LIMIT 50",
        )
        self.q_zone_read = self._read(
            "SELECT * FROM inventory_by_zone WHERE zone_id = ?"
        )
        self.q_health = self._read(
            "SELECT product_id FROM inventory_by_product WHERE product_id = ?",
            ConsistencyLevel.QUORUM,
        )
        self.w_product = self.session.prepare(
            "INSERT INTO inventory_by_product (product_id,total_on_hand,total_reserved,last_version,updated_at) "
            "VALUES (?,?,?,?,?)"
        )
        self.w_zone = self.session.prepare(
            "INSERT INTO inventory_by_product_zone "
            "(product_id,zone_id,on_hand,reserved,last_version,updated_at) VALUES (?,?,?,?,?,?)"
        )
        self.w_zone_view = self.session.prepare(
            "INSERT INTO inventory_by_zone "
            "(zone_id,product_id,on_hand,reserved,last_version,updated_at) VALUES (?,?,?,?,?,?)"
        )
        self.w_order = self.session.prepare(
            "INSERT INTO orders_by_id (order_id,product_id,zone_id,quantity,items_json,status,updated_at) "
            "VALUES (?,?,?,?,?,?,?)"
        )
        self.w_history = self.session.prepare(
            "INSERT INTO event_history_by_product "
            "(product_id,processed_at,event_id,event_type,event_version,status,supplier_id,original_event) "
            "VALUES (?,?,?,?,?,?,?,?)"
        )
        self.w_seen = self.session.prepare(
            "INSERT INTO processed_events_by_product "
            "(product_id,event_id,event_version,status,processed_at) VALUES (?,?,?,?,?)"
        )

    def _read(self, cql: str, level=ConsistencyLevel.QUORUM):
        prepared = self.session.prepare(cql)
        prepared.consistency_level = level
        return prepared

    def healthy(self) -> bool:
        try:
            # A system.local read only proves that one node is alive. QUORUM
            # on the replicated keyspace proves writes can still reach 2/3.
            self.session.execute(self.q_health, ("__health_probe__",), timeout=2).one()
            return True
        except Exception:
            return False

    def close(self) -> None:
        self.cluster.shutdown()

    def _append_audit(self, batch, event: dict, status: str, now: datetime) -> None:
        batch.add(
            self.w_history,
            (
                event["product_id"], uuid1(), UUID(event["event_id"]),
                event["event_type"], event["version"], status,
                event.get("supplier_id"), json.dumps(event, ensure_ascii=False, sort_keys=True),
            ),
        )
        batch.add(
            self.w_seen,
            (event["product_id"], UUID(event["event_id"]), event["version"], status, now),
        )

    @staticmethod
    def _order_items(items: list[dict]) -> list[dict]:
        return [
            {"product_id": x["product_id"], "zone_id": x["zone_id"], "quantity": x["quantity"]}
            for x in items
        ]

    def _apply_multi_order(self, event: dict, order_row, now: datetime) -> str:
        """Apply every order position in one logged batch across product partitions."""
        creating = event["event_type"] == "ORDER_CREATED"
        stored = json.loads(order_row.items_json) if order_row and order_row.items_json else None
        if creating:
            if order_row:
                raise RejectedEvent("ORDER_EXISTS", "order_id already exists")
            items = event["items"]
        else:
            if not order_row or order_row.status != "CREATED":
                raise RejectedEvent("ORDER_NOT_CREATED", "order is not in CREATED status")
            items = event.get("items") or stored
            if self._order_items(items) != stored:
                raise RejectedEvent("ORDER_MISMATCH", "completion positions differ from created order")

        batch = BatchStatement(batch_type=BatchType.LOGGED, consistency_level=ConsistencyLevel.QUORUM)
        for index, item in enumerate(items):
            product_id, zone_id, qty = item["product_id"], item["zone_id"], item["quantity"]
            row = self.session.execute(self.q_product, (product_id,)).one()
            product = Product(
                row.total_on_hand or 0, row.total_reserved or 0, row.last_version or 0
            ) if row else Product()
            version = item.get("version") or (
                event["version"] if index == 0 else product.last_version + 1
            )
            if version != product.last_version + 1:
                raise RejectedEvent(
                    "VERSION_CONFLICT", f"{product_id}: expected {product.last_version + 1}, got {version}"
                )
            zone_row = self.session.execute(self.q_zone, (product_id, zone_id)).one()
            zone = Zone(
                zone_row.on_hand or 0, zone_row.reserved or 0, zone_row.last_version or 0
            ) if zone_row else Zone()
            item_event = {
                **event, "product_id": product_id, "zone_id": zone_id,
                "quantity": qty, "version": version, "items": None,
            }
            pseudo_order = None if creating else Order(
                event["order_id"], product_id, zone_id, qty, "CREATED"
            )
            change = transition(item_event, product, {zone_id: zone}, pseudo_order)
            next_zone = change.zones[zone_id]
            batch.add(
                self.w_product,
                (product_id, change.product.on_hand, change.product.reserved, version, now),
            )
            batch.add(
                self.w_zone,
                (product_id, zone_id, next_zone.on_hand, next_zone.reserved, version, now),
            )
            batch.add(
                self.w_zone_view,
                (zone_id, product_id, next_zone.on_hand, next_zone.reserved, version, now),
            )
            self._append_audit(batch, {**item_event, "items": items}, "applied", now)

        stored_items = self._order_items(items)
        first = stored_items[0]
        batch.add(
            self.w_order,
            (
                event["order_id"], first["product_id"], first["zone_id"],
                sum(x["quantity"] for x in stored_items),
                json.dumps(stored_items, sort_keys=True),
                "CREATED" if creating else "COMPLETED", now,
            ),
        )
        self.session.execute(batch, timeout=15)
        return "applied"

    def apply(self, event: dict) -> str:
        product_id = event["product_id"]
        event_id = UUID(event["event_id"])
        if self.session.execute(self.q_seen, (product_id, event_id)).one():
            return "duplicate"
        order_row = None
        if event.get("order_id"):
            order_row = self.session.execute(self.q_order, (event["order_id"],)).one()
        stored_items = (
            json.loads(order_row.items_json)
            if order_row and order_row.items_json else None
        )
        if event["event_type"] in {"ORDER_CREATED", "ORDER_COMPLETED"} and (
            len(event.get("items") or []) > 1 or len(stored_items or []) > 1
        ):
            return self._apply_multi_order(event, order_row, datetime.now(timezone.utc))
        if event["event_type"] == "PRODUCT_RELEASED" and len(stored_items or []) > 1:
            raise RejectedEvent(
                "MULTI_ORDER_RELEASE", "release positions separately, or complete the whole order"
            )
        row = self.session.execute(self.q_product, (product_id,)).one()
        product = Product(
            row.total_on_hand or 0, row.total_reserved or 0, row.last_version or 0
        ) if row else Product()
        version = event["version"]
        now = datetime.now(timezone.utc)
        if version <= product.last_version:
            batch = BatchStatement(batch_type=BatchType.LOGGED, consistency_level=ConsistencyLevel.QUORUM)
            self._append_audit(batch, event, "ignored_old", now)
            self.session.execute(batch, timeout=10)
            return "ignored_old"
        if version != product.last_version + 1:
            raise RejectedEvent(
                "VERSION_GAP", f"expected version {product.last_version + 1}, got {version}"
            )

        zone_ids = {event["zone_id"]}
        if event.get("to_zone_id"):
            zone_ids.add(event["to_zone_id"])
        zones: dict[str, Zone] = {}
        for zone_id in zone_ids:
            z = self.session.execute(self.q_zone, (product_id, zone_id)).one()
            zones[zone_id] = Zone(z.on_hand or 0, z.reserved or 0, z.last_version or 0) if z else Zone()
        order = Order(
            order_row.order_id, order_row.product_id, order_row.zone_id,
            order_row.quantity, order_row.status,
        ) if order_row else None
        change = transition(event, product, zones, order)

        # A logged batch makes the event log, dedupe key and all three query projections
        # eventually apply together. It is atomic in Cassandra's batchlog sense, but
        # Cassandra does not provide cross-partition isolation to concurrent readers.
        batch = BatchStatement(batch_type=BatchType.LOGGED, consistency_level=ConsistencyLevel.QUORUM)
        batch.add(
            self.w_product,
            (product_id, change.product.on_hand, change.product.reserved, version, now),
        )
        for zone_id, state in change.zones.items():
            batch.add(
                self.w_zone,
                (product_id, zone_id, state.on_hand, state.reserved, version, now),
            )
            batch.add(
                self.w_zone_view,
                (zone_id, product_id, state.on_hand, state.reserved, version, now),
            )
        if change.order is not None and change.order != order:
            o = change.order
            items = [{"product_id": o.product_id, "zone_id": o.zone_id, "quantity": o.quantity}]
            batch.add(
                self.w_order,
                (o.order_id, o.product_id, o.zone_id, o.quantity,
                 json.dumps(items, sort_keys=True), o.status, now),
            )
        self._append_audit(batch, event, "applied", now)
        self.session.execute(batch, timeout=10)
        return "applied"

    def product_state(self, product_id: str) -> dict:
        # These are two QUORUM reads; there is still no cross-table snapshot.
        row = self.session.execute(self.q_product, (product_id,)).one()
        zones = list(self.session.execute(self.q_zones, (product_id,)))
        return {
            "product_id": product_id,
            "total_on_hand": row.total_on_hand if row else 0,
            "total_reserved": row.total_reserved if row else 0,
            "available": (row.total_on_hand - row.total_reserved) if row else 0,
            "last_version": row.last_version if row else 0,
            "zones": [
                {
                    "zone_id": z.zone_id, "on_hand": z.on_hand, "reserved": z.reserved,
                    "available": z.on_hand - z.reserved,
                }
                for z in zones
            ],
        }

    def zone_state(self, zone_id: str) -> list[dict]:
        return [
            {"product_id": r.product_id, "on_hand": r.on_hand, "reserved": r.reserved}
            for r in self.session.execute(self.q_zone_read, (zone_id,))
        ]

    def history(self, product_id: str) -> list[dict]:
        return [
            {
                "event_id": str(r.event_id), "event_type": r.event_type,
                "version": r.event_version, "status": r.status,
                "supplier_id": r.supplier_id, "original_event": json.loads(r.original_event),
            }
            for r in self.session.execute(self.q_history, (product_id,))
        ]

    def order_state(self, order_id: str) -> dict | None:
        row = self.session.execute(self.q_order, (order_id,)).one()
        if not row:
            return None
        return {
            "order_id": row.order_id, "product_id": row.product_id,
            "zone_id": row.zone_id, "quantity": row.quantity, "status": row.status,
            "items": json.loads(row.items_json) if row.items_json else [],
        }
