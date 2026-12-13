"""Load reference records used to constrain synthetic live events."""

from __future__ import annotations

import csv
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, List


@dataclass(frozen=True)
class StoreRef:
    store_id: str
    latitude: float
    longitude: float


@dataclass
class ReferenceData:
    stores: List[StoreRef]
    sku_prices: Dict[str, float]
    assortment: Dict[str, List[str]]


def _normalise(value: str) -> str:
    return re.sub(r"[^a-z0-9]", "", str(value).strip().lower())


def _read_csv(path: Path) -> List[dict]:
    if not path.exists():
        raise FileNotFoundError(
            f"Required dataset file not found: {path}. "
            "Extract dark_store_custom_dataset.zip into data/raw/ first."
        )
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        if not reader.fieldnames:
            raise ValueError(f"No CSV header found in {path}")
        return list(reader)


def _value(row: dict, aliases: tuple[str, ...], *, required: bool = True, default=None):
    normalized = {_normalise(key): value for key, value in row.items() if key is not None}
    for alias in aliases:
        key = _normalise(alias)
        if key in normalized and normalized[key] not in (None, ""):
            return normalized[key]
    if required:
        raise ValueError(
            "Could not find a required column. Tried "
            + ", ".join(aliases)
            + ". Actual columns: "
            + ", ".join(str(key) for key in row.keys())
        )
    return default


def _float(value, field_name: str) -> float:
    try:
        return float(str(value).replace(",", "").strip())
    except (TypeError, ValueError) as exc:
        raise ValueError(f"Invalid numeric value for {field_name}: {value!r}") from exc


def _is_active(value: object) -> bool:
    return str(value).strip().lower() not in {
        "0", "false", "no", "n", "inactive", "disabled", "off"
    }


def load_reference_data(data_dir: str | Path) -> ReferenceData:
    """Load stores, SKU prices and valid store-SKU assortment pairs."""
    root = Path(data_dir)
    store_rows = _read_csv(root / "dark_stores.csv")
    sku_rows = _read_csv(root / "sku_catalogue.csv")
    capacity_rows = _read_csv(root / "store_sku_capacity.csv")

    stores: List[StoreRef] = []
    for row in store_rows:
        store_id = str(_value(row, ("store_id", "dark_store_id", "store_code"))).strip()
        latitude = _float(
            _value(row, ("latitude", "lat", "store_latitude", "store_lat")),
            "store latitude",
        )
        longitude = _float(
            _value(row, ("longitude", "lon", "lng", "store_longitude", "store_lon")),
            "store longitude",
        )
        if not (-90 <= latitude <= 90 and -180 <= longitude <= 180):
            raise ValueError(f"Invalid coordinates for store {store_id}: {latitude}, {longitude}")
        stores.append(StoreRef(store_id, latitude, longitude))

    sku_prices: Dict[str, float] = {}
    for row in sku_rows:
        sku_id = str(_value(row, ("sku_id", "product_id", "item_id", "sku_code"))).strip()
        raw_price = _value(
            row,
            (
                "unit_price", "selling_price", "sale_price", "price", "mrp",
                "unit_mrp", "price_inr", "list_price_inr",
            ),
            required=False,
            default="0",
        )
        sku_prices[sku_id] = max(0.0, _float(raw_price, f"price for SKU {sku_id}"))

    store_ids = {store.store_id for store in stores}
    sku_ids = set(sku_prices)
    assortment: Dict[str, set] = {store_id: set() for store_id in store_ids}
    for row in capacity_rows:
        store_id = str(_value(row, ("store_id", "dark_store_id", "store_code"))).strip()
        sku_id = str(_value(row, ("sku_id", "product_id", "item_id", "sku_code"))).strip()
        if store_id not in store_ids or sku_id not in sku_ids:
            continue

        # Exact names in the supplied dataset are assortment_active_flag and
        # sku_capacity_units. Generic aliases remain for compatible variants.
        active_value = _value(
            row,
            ("assortment_active_flag", "is_active", "active", "assortment_status"),
            required=False,
            default="true",
        )
        if not _is_active(active_value):
            continue

        capacity_raw = _value(
            row,
            (
                "sku_capacity_units", "max_capacity", "maximum_capacity",
                "capacity", "max_stock", "max_units",
            ),
            required=False,
            default=None,
        )
        if capacity_raw not in (None, "") and _float(capacity_raw, "SKU capacity") <= 0:
            continue
        assortment[store_id].add(sku_id)

    result = {store_id: sorted(values) for store_id, values in assortment.items() if values}
    if not stores:
        raise ValueError("dark_stores.csv contains no stores")
    if not sku_prices:
        raise ValueError("sku_catalogue.csv contains no SKUs")
    if not result:
        raise ValueError(
            "No valid store-SKU assortment pairs were found. Check the IDs in "
            "dark_stores.csv, sku_catalogue.csv and store_sku_capacity.csv."
        )

    eligible_stores = [store for store in stores if store.store_id in result]
    return ReferenceData(eligible_stores, sku_prices, result)
