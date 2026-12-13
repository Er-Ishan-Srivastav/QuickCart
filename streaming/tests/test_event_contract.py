import random
from datetime import datetime, timezone

from quickcart_simulator.data import ReferenceData, StoreRef
from quickcart_simulator.events import build_order_events, build_rider_location_event


def reference_data():
    return ReferenceData(
        stores=[StoreRef("DS017", 19.076, 72.877)],
        sku_prices={"SKU0001": 100.0, "SKU0025": 80.5, "SKU0030": 50.0},
        assortment={"DS017": ["SKU0001", "SKU0025", "SKU0030"]},
    )


def assert_envelope(event, event_type):
    assert event["event_id"]
    assert event["event_type"] == event_type
    assert event["schema_version"] == 1
    assert event["event_time"].endswith("Z")
    assert event["producer"] == "quickcart-simulator"
    assert event["entity_id"]
    assert isinstance(event["payload"], dict)


def test_order_and_inventory_events_follow_shared_contract():
    data = reference_data()
    now = datetime(2026, 12, 13, 10, 0, tzinfo=timezone.utc)
    order, movements, store = build_order_events(data, random.Random(42), 1, now)

    assert_envelope(order, "order_placed")
    payload = order["payload"]
    assert payload["order_id"] == order["entity_id"]
    assert payload["items"]
    assert all(item["quantity"] > 0 for item in payload["items"])
    assert all(item["sku_id"] in data.assortment[store.store_id] for item in payload["items"])
    assert isinstance(payload["cart_value"], float)
    assert len(movements) == len(payload["items"])

    for movement in movements:
        assert_envelope(movement, "inventory_event")
        assert movement["payload"]["quantity_delta"] < 0
        assert movement["payload"]["reason"] == "sale"
        assert movement["payload"]["order_id"] == payload["order_id"]


def test_rider_location_event_has_valid_coordinates_and_speed():
    data = reference_data()
    now = datetime(2026, 12, 13, 10, 0, tzinfo=timezone.utc)
    event = build_rider_location_event(data, random.Random(11), "RDR001", now)

    assert_envelope(event, "rider_location")
    payload = event["payload"]
    assert payload["rider_id"] == event["entity_id"]
    assert -90 <= payload["lat"] <= 90
    assert -180 <= payload["lon"] <= 180
    assert payload["speed_kmph"] >= 0
