import pytest
from services.domain import normalize_basket, recommended_restock_quantity
from services.events import event_envelope

def test_normalize_basket_merges_duplicates_and_sorts():
    assert normalize_basket([
        {"sku_id":"SKU2","quantity":1},
        {"sku_id":"SKU1","quantity":2},
        {"sku_id":"SKU2","quantity":2},
    ]) == [
        {"sku_id":"SKU1","quantity":2},
        {"sku_id":"SKU2","quantity":3},
    ]

def test_normalize_basket_rejects_invalid_quantities():
    with pytest.raises(ValueError):
        normalize_basket([{"sku_id":"SKU1","quantity":0}])

def test_normalize_basket_rejects_empty_or_over_limit():
    with pytest.raises(ValueError):
        normalize_basket([])
    with pytest.raises(ValueError):
        normalize_basket([{"sku_id":"SKU1","quantity":101}])

def test_restock_quantity_accounts_for_safety_and_available_stock():
    assert recommended_restock_quantity(12.2, 5, 7) == 11
    assert recommended_restock_quantity(2, 0, 9) == 0

def test_event_envelope_has_dedup_and_event_time_fields():
    event = event_envelope("order_placed", "ORD-1", {"items": []})
    assert event["event_id"]
    assert event["entity_id"] == "ORD-1"
    assert event["schema_version"] == 1
    assert event["event_time"].endswith("Z") or event["event_time"].endswith("+00:00")
