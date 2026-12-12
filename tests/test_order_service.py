import json
import pytest

from services.order_service import OrderService


class FakeRedis:
    def __init__(self):
        self.sets = {
            "qc:stores": {"DS001", "DS002", "DS003"},
            "qc:assortment:DS001": {"SKU001"},
            "qc:assortment:DS002": {"SKU001", "SKU002"},
            "qc:assortment:DS003": {"SKU001", "SKU002"},
        }
        self.hashes = {
            "qc:store:DS001": {"store_name": "Near Store", "latitude": "19.0000", "longitude": "72.0000"},
            "qc:store:DS002": {"store_name": "Second Store", "latitude": "19.0200", "longitude": "72.0000"},
            "qc:store:DS003": {"store_name": "Far Store", "latitude": "19.0500", "longitude": "72.0000"},
            "qc:sku:SKU001": {"product_name": "Apples", "list_price_inr": "10.00"},
            "qc:sku:SKU002": {"product_name": "Bread", "list_price_inr": "25.00"},
        }
        self.values = {}
        self.lists = {}
        self.streams = []

    def smembers(self, key):
        return self.sets.get(key, set())

    def sismember(self, key, value):
        return value in self.sets.get(key, set())

    def hgetall(self, key):
        return dict(self.hashes.get(key, {}))

    def hget(self, key, field):
        return self.hashes.get(key, {}).get(field)

    def get(self, key):
        return self.values.get(key)

    def incr(self, key, amount=1):
        value = int(self.values.get(key, 0)) + int(amount)
        self.values[key] = value
        return value

    def geosearch(self, *args, **kwargs):
        return []

    def lpush(self, key, value):
        self.lists.setdefault(key, []).insert(0, value)

    def ltrim(self, key, start, end):
        self.lists[key] = self.lists.get(key, [])[start:end + 1]

    def set(self, key, value, **kwargs):
        if kwargs.get("nx") and key in self.values:
            return False
        self.values[key] = value
        return True

    def xadd(self, key, fields):
        self.streams.append((key, fields))

    def publish(self, channel, payload):
        return 1


def build_service(monkeypatch, reserve_outcomes=None):
    redis = FakeRedis()
    service = OrderService(redis)
    attempts = []
    outcomes = list(reserve_outcomes or [])

    def reserve(order, store_id, event):
        attempts.append(store_id)
        result = outcomes.pop(0) if outcomes else (True, "reserved")
        if result[0]:
            redis.hashes[f"qc:order:{order['order_id']}"] = {
                "order_json": json.dumps(order),
                "status": "accepted",
                "reservation_state": "reserved",
            }
        return result

    service.inventory.reserve = reserve
    service.inventory.get_stock = lambda store, sku: {
        "on_hand": 20, "reserved": 2, "available": 18, "reorder_point": 3,
    }
    return service, redis, attempts


def test_order_selects_nearest_store_that_has_entire_basket(monkeypatch):
    service, _, attempts = build_service(monkeypatch)
    order = service.place_order({
        "order_id": "TEST-1",
        "customer_lat": 19.0001,
        "customer_lon": 72.0000,
        "items": [{"sku_id": "SKU001", "quantity": 1}, {"sku_id": "SKU002", "quantity": 1}],
    })
    assert order["selected_store_id"] == "DS002"
    assert attempts == ["DS002"]


def test_order_retries_next_store_when_atomic_reservation_fails(monkeypatch):
    service, _, attempts = build_service(monkeypatch, [
        (False, "insufficient_stock:SKU001"),
        (True, "reserved"),
    ])
    order = service.place_order({
        "order_id": "TEST-2",
        "customer_lat": 19.0001,
        "customer_lon": 72.0000,
        "items": [{"sku_id": "SKU001", "quantity": 1}],
    })
    assert order["selected_store_id"] == "DS002"
    assert attempts == ["DS001", "DS002"]


def test_server_calculates_price_and_merges_duplicate_skus(monkeypatch):
    service, _, _ = build_service(monkeypatch)
    order = service.place_order({
        "order_id": "TEST-3",
        "customer_lat": 19.0001,
        "customer_lon": 72.0000,
        "cart_value": 0.01,
        "items": [
            {"sku_id": "SKU001", "quantity": 1},
            {"sku_id": "SKU001", "quantity": 2},
        ],
    })
    assert order["items"] == [{"sku_id": "SKU001", "quantity": 3}]
    assert order["cart_value"] == 30.0


def test_repeated_order_id_returns_existing_order_without_second_reservation(monkeypatch):
    service, _, attempts = build_service(monkeypatch)
    first = service.place_order({
        "order_id": "TEST-4", "customer_lat": 19.0001, "customer_lon": 72.0,
        "items": [{"sku_id": "SKU001", "quantity": 1}],
    })
    second = service.place_order({
        "order_id": "TEST-4", "customer_lat": 19.0001, "customer_lon": 72.0,
        "items": [{"sku_id": "SKU001", "quantity": 99}],
    })
    assert second == first
    assert attempts == ["DS001"]


def test_unknown_sku_is_rejected(monkeypatch):
    service, _, _ = build_service(monkeypatch)
    with pytest.raises(ValueError, match="Unknown SKU"):
        service.place_order({
            "customer_lat": 19.0, "customer_lon": 72.0,
            "items": [{"sku_id": "MISSING", "quantity": 1}],
        })


def test_invalid_coordinates_are_rejected(monkeypatch):
    service, _, _ = build_service(monkeypatch)
    with pytest.raises(ValueError, match="Invalid customer coordinates"):
        service.place_order({
            "customer_lat": 120.0, "customer_lon": 72.0,
            "items": [{"sku_id": "SKU001", "quantity": 1}],
        })
