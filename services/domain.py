"""Pure QuickCart domain helpers shared by API, ML and test modules."""

def normalize_basket(items: list[dict], max_quantity_per_sku: int = 100) -> list[dict]:
    if not items:
        raise ValueError("Order must contain at least one item")
    quantities: dict[str, int] = {}
    for item in items:
        sku_id = str(item.get("sku_id", "")).strip()
        if not sku_id:
            raise ValueError("Every order item must include sku_id")
        try:
            quantity = int(item["quantity"])
        except (KeyError, TypeError, ValueError) as exc:
            raise ValueError(f"Invalid quantity for {sku_id}") from exc
        if quantity <= 0:
            raise ValueError(f"Quantity must be positive for {sku_id}")
        quantities[sku_id] = quantities.get(sku_id, 0) + quantity
        if quantities[sku_id] > max_quantity_per_sku:
            raise ValueError(f"Quantity exceeds {max_quantity_per_sku} for {sku_id}")
    return [{"sku_id": sku, "quantity": qty} for sku, qty in sorted(quantities.items())]

def recommended_restock_quantity(predicted_units: float, safety_stock: int, available_stock: int) -> int:
    import math
    return max(0, int(math.ceil(float(predicted_units) + int(safety_stock) - int(available_stock))))
