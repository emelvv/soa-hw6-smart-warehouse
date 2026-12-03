import unittest
from datetime import datetime, timezone
from uuid import uuid4

from app.domain import Order, Product, RejectedEvent, Zone, transition


def event(kind, qty, version, zone="A", **extra):
    return {
        "event_id": str(uuid4()), "event_type": kind, "product_id": "p1",
        "zone_id": zone, "quantity": qty, "version": version,
        "occurred_at": datetime.now(timezone.utc).isoformat(), **extra,
    }


class TransitionTest(unittest.TestCase):
    def test_eight_event_types_preserve_balances(self):
        product = Product()
        zones = {"A": Zone()}
        order = None
        cases = [
            event("PRODUCT_RECEIVED", 100, 1),
            event("PRODUCT_RESERVED", 30, 2),
            event("PRODUCT_MOVED", 20, 3, to_zone_id="B"),
            event("PRODUCT_SHIPPED", 10, 4, zone="A"),
            event("ORDER_CREATED", 15, 5, order_id="o1"),
            event("ORDER_COMPLETED", 15, 6, order_id="o1"),
            event("PRODUCT_RELEASED", 10, 7),
            event("INVENTORY_COUNTED", 70, 8),
        ]
        for item in cases:
            changed = transition(item, product, zones, order)
            product, zones, order = changed.product, changed.zones, changed.order
            if item["version"] == 6:
                self.assertEqual((product.on_hand, product.reserved), (75, 30))
        self.assertEqual((product.on_hand, product.reserved), (110, 20))
        self.assertEqual((zones["A"].on_hand, zones["A"].reserved, zones["A"].available), (90, 20, 70))
        self.assertEqual((zones["B"].on_hand, zones["B"].reserved), (20, 0))
        self.assertEqual(order.status, "COMPLETED")

    def test_invalid_shipment_and_counted_availability(self):
        current = Product(5, 3, 1)
        zones = {"A": Zone(5, 3, 1)}
        with self.assertRaises(RejectedEvent):
            transition(event("PRODUCT_SHIPPED", 3, 2), current, zones)
        counted = transition(event("INVENTORY_COUNTED", 2, 2), current, zones)
        self.assertEqual((counted.zones["A"].on_hand, counted.zones["A"].reserved), (5, 3))
        self.assertEqual(counted.zones["A"].available, 2)
        zero = transition(event("INVENTORY_COUNTED", 0, 2), current, zones)
        self.assertEqual((zero.zones["A"].on_hand, zero.zones["A"].available), (3, 0))

    def test_order_release_updates_order_and_reservation(self):
        current = Product(10, 4, 2)
        zones = {"A": Zone(10, 4, 2)}
        order = Order("o1", "p1", "A", 4, "CREATED")
        changed = transition(event("PRODUCT_RELEASED", 4, 3, order_id="o1"), current, zones, order)
        self.assertEqual(changed.product.reserved, 0)
        self.assertEqual(changed.order.status, "RELEASED")


if __name__ == "__main__":
    unittest.main()
