"""Streaming validation of the QuickCart source CSV dataset.

The file names and row-count expectations come from docs/DATASET_HANDOFF.md.
Column names are resolved from conservative aliases. A check is marked NOT RUN
when a required column cannot be identified; the validator never guesses a
column value or silently treats missing fields as valid.
"""

from __future__ import annotations

import csv
import json
import re
from collections import defaultdict
from datetime import date, datetime, time
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any, Iterable

EXPECTED_ROWS = {
    "dark_stores.csv": 20,
    "sku_catalogue.csv": 2_000,
    "store_sku_capacity.csv": 12_000,
    "orders.csv": 15_000,
    "order_items.csv": 30_892,
    "daily_store_sku_demand.csv": 2_400_000,
    "weather_daily.csv": 60,
    "festival_calendar.csv": 60,
}
DATA_DICTIONARY = "README_DATA_DICTIONARY.txt"

ALIASES = {
    "store_id": ("store_id", "dark_store_id", "store_code"),
    "sku_id": ("sku_id", "product_id", "item_id"),
    "order_id": ("order_id", "order_number", "order_key"),
    "customer_id": ("customer_id", "customer_code"),
    "order_timestamp": (
        "order_timestamp", "order_time", "order_date", "created_at",
        "placed_at", "order_placed_at", "requested_at", "datetime",
    ),
    "order_total": (
        "order_total", "total_amount", "grand_total", "cart_value",
        "order_value", "total_price", "amount",
    ),
    "quantity": ("quantity", "qty", "units", "units_sold", "item_quantity"),
    "unit_price": ("unit_price", "selling_price", "price_per_unit", "price"),
    "line_total": ("line_total", "item_total", "line_amount", "total_price", "amount"),
    "demand_date": ("business_date", "demand_date", "date", "order_date"),
    "demand_units": ("units_sold", "demand_units", "quantity", "units", "total_units"),
    "demand_sales": ("gross_sales", "revenue", "sales_amount", "gross_revenue"),
    "active_flag": ("is_active", "active", "assortment_status", "status"),
}

KNOWN_LIMITATIONS = [
    "Historical source order timestamps are at midnight; they are not genuine time-of-day labels.",
    "The source has no current inventory movement history.",
    "The source has no customer-location history.",
    "The source has no rider master/location history.",
    "The source has no actual delivery-completion labels.",
    "Some historical order-item store/SKU pairs fall outside the declared store assortment; preserve and report these exceptions.",
    "Some product/category/subcategory mappings are inconsistent; validate mappings before category-level analysis.",
    "Store coordinates are illustrative and are not independently verified premises.",
]


def _normalise_name(value: str) -> str:
    return re.sub(r"[^a-z0-9]", "", value.strip().lower())


def resolve_column(fieldnames: Iterable[str] | None, logical_name: str) -> str | None:
    """Resolve a known column alias without modifying the original header."""
    if not fieldnames:
        return None
    by_normalised = {_normalise_name(name): name for name in fieldnames if name}
    for candidate in ALIASES.get(logical_name, (logical_name,)):
        actual = by_normalised.get(_normalise_name(candidate))
        if actual is not None:
            return actual
    return None


def _find_file(root: Path, filename: str) -> Path | None:
    direct = root / filename
    if direct.is_file():
        return direct
    target = filename.lower()
    matches = [path for path in root.rglob("*") if path.is_file() and path.name.lower() == target]
    return sorted(matches)[0] if matches else None


def _open_csv(path: Path):
    return path.open("r", encoding="utf-8-sig", newline="")


def _inspect_csv(path: Path) -> tuple[list[str], int]:
    with _open_csv(path) as handle:
        reader = csv.DictReader(handle)
        headers = reader.fieldnames or []
        count = sum(1 for _ in reader)
    return headers, count


def _iter_rows(path: Path):
    with _open_csv(path) as handle:
        reader = csv.DictReader(handle)
        yield from reader


def _check(name: str, status: str, details: str, **extra: Any) -> dict[str, Any]:
    result = {"name": name, "status": status, "details": details}
    result.update(extra)
    return result


def _decimal(value: Any) -> Decimal | None:
    if value is None or str(value).strip() == "":
        return None
    try:
        return Decimal(str(value).strip())
    except (InvalidOperation, ValueError):
        return None


def _to_date(value: Any) -> str | None:
    if value is None:
        return None
    raw = str(value).strip()
    if not raw:
        return None
    try:
        return date.fromisoformat(raw[:10]).isoformat()
    except ValueError:
        pass
    try:
        return datetime.fromisoformat(raw.replace("Z", "+00:00")).date().isoformat()
    except ValueError:
        return None


def _is_midnight(value: Any) -> bool | None:
    if value is None or not str(value).strip():
        return None
    raw = str(value).strip()
    try:
        parsed = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        return parsed.time().replace(tzinfo=None) == time(0, 0)
    except ValueError:
        # Date-only values encode no time-of-day and are therefore midnight-level.
        try:
            date.fromisoformat(raw[:10])
            return True
        except ValueError:
            return None


def _unique_values(path: Path, column: str) -> tuple[int, int, int]:
    seen: set[str] = set()
    duplicates = 0
    blanks = 0
    rows = 0
    for row in _iter_rows(path):
        rows += 1
        value = (row.get(column) or "").strip()
        if not value:
            blanks += 1
            continue
        if value in seen:
            duplicates += 1
        else:
            seen.add(value)
    return rows, duplicates, blanks


def run_dataset_validation(input_root: str | Path) -> dict[str, Any]:
    """Validate required files, expected counts, references and documented caveats.

    Large CSVs are streamed. Only small dimension tables and order-item
    aggregates are held in memory; the 2.4-million-row demand file is scanned
    once and is never loaded wholesale.
    """
    root = Path(input_root).expanduser().resolve()
    checks: list[dict[str, Any]] = []
    files: dict[str, Path] = {}
    headers: dict[str, list[str]] = {}
    counts: dict[str, int] = {}

    if not root.exists():
        return {
            "input_root": str(root),
            "overall_status": "FAIL",
            "checks": [_check("input_directory", "FAIL", f"Input directory does not exist: {root}")],
            "known_limitations": KNOWN_LIMITATIONS,
        }

    for filename, expected_count in EXPECTED_ROWS.items():
        path = _find_file(root, filename)
        if path is None:
            checks.append(_check("file_exists:" + filename, "FAIL", "Required source file was not found."))
            continue
        files[filename] = path
        try:
            fieldnames, actual_count = _inspect_csv(path)
        except (OSError, csv.Error, UnicodeError) as exc:
            checks.append(_check("csv_readable:" + filename, "FAIL", f"Could not read CSV: {exc}"))
            continue
        headers[filename] = fieldnames
        counts[filename] = actual_count
        checks.append(_check("row_count:" + filename,
                             "PASS" if actual_count == expected_count else "FAIL",
                             f"Observed {actual_count:,} data rows; expected {expected_count:,}.",
                             observed=actual_count, expected=expected_count, path=str(path)))
        checks.append(_check("headers_present:" + filename,
                             "PASS" if fieldnames else "FAIL",
                             f"Found {len(fieldnames)} header columns.", headers=fieldnames))

    dictionary_path = _find_file(root, DATA_DICTIONARY)
    checks.append(_check(
        "data_dictionary",
        "PASS" if dictionary_path else "FAIL",
        f"Found {dictionary_path}" if dictionary_path else f"Required {DATA_DICTIONARY} was not found.",
    ))

    # Unique identifiers in dimension and header tables.
    unique_specs = [
        ("dark_stores.csv", "store_id", "unique_store_ids"),
        ("sku_catalogue.csv", "sku_id", "unique_sku_ids"),
        ("orders.csv", "order_id", "unique_order_ids"),
    ]
    for filename, logical, check_name in unique_specs:
        if filename not in files or filename not in headers:
            checks.append(_check(check_name, "NOT RUN", f"{filename} is unavailable."))
            continue
        column = resolve_column(headers[filename], logical)
        if column is None:
            checks.append(_check(check_name, "NOT RUN", f"Could not identify the {logical} column in {filename}; inspect the data dictionary and update ALIASES if needed."))
            continue
        row_count, duplicates, blanks = _unique_values(files[filename], column)
        checks.append(_check(check_name, "PASS" if duplicates == 0 and blanks == 0 else "FAIL",
                             f"Checked {row_count:,} rows; duplicate keys: {duplicates:,}; blank keys: {blanks:,}.",
                             column=column, duplicate_count=duplicates, blank_count=blanks))

    # Load small reference keys and order headers for relationship checks.
    store_ids: set[str] = set()
    sku_ids: set[str] = set()
    order_map: dict[str, dict[str, Any]] = {}
    assortment: set[tuple[str, str]] = set()
    if "dark_stores.csv" in files and "dark_stores.csv" in headers:
        store_col = resolve_column(headers["dark_stores.csv"], "store_id")
        if store_col:
            store_ids = {(row.get(store_col) or "").strip() for row in _iter_rows(files["dark_stores.csv"])} - {""}
        else:
            checks.append(_check("store_reference_keys", "NOT RUN", "Could not identify the store_id column in dark_stores.csv."))

    if "sku_catalogue.csv" in files and "sku_catalogue.csv" in headers:
        sku_col = resolve_column(headers["sku_catalogue.csv"], "sku_id")
        if sku_col:
            sku_ids = {(row.get(sku_col) or "").strip() for row in _iter_rows(files["sku_catalogue.csv"])} - {""}
        else:
            checks.append(_check("sku_reference_keys", "NOT RUN", "Could not identify the sku_id column in sku_catalogue.csv."))

    if "orders.csv" in files and "orders.csv" in headers:
        order_col = resolve_column(headers["orders.csv"], "order_id")
        store_col = resolve_column(headers["orders.csv"], "store_id")
        timestamp_col = resolve_column(headers["orders.csv"], "order_timestamp")
        total_col = resolve_column(headers["orders.csv"], "order_total")
        if order_col:
            for row in _iter_rows(files["orders.csv"]):
                order_id = (row.get(order_col) or "").strip()
                if not order_id:
                    continue
                order_map[order_id] = {
                    "store_id": (row.get(store_col) or "").strip() if store_col else None,
                    "date": _to_date(row.get(timestamp_col)) if timestamp_col else None,
                    "total": _decimal(row.get(total_col)) if total_col else None,
                }
        else:
            checks.append(_check("order_header_index", "NOT RUN", "Could not identify orders.order_id; relationship checks cannot be joined."))

        if timestamp_col:
            total_timestamps = 0
            midnight_timestamps = 0
            invalid_timestamps = 0
            for row in _iter_rows(files["orders.csv"]):
                total_timestamps += 1
                result = _is_midnight(row.get(timestamp_col))
                if result is True:
                    midnight_timestamps += 1
                elif result is None:
                    invalid_timestamps += 1
            all_midnight = total_timestamps > 0 and midnight_timestamps == total_timestamps
            checks.append(_check(
                "source_order_timestamps_are_midnight",
                "PASS" if all_midnight and invalid_timestamps == 0 else "FAIL",
                f"{midnight_timestamps:,}/{total_timestamps:,} timestamps are midnight/date-only; invalid/unparsed: {invalid_timestamps:,}. These values are not genuine time-of-day labels.",
                midnight_count=midnight_timestamps, total_count=total_timestamps, invalid_count=invalid_timestamps,
            ))
        else:
            checks.append(_check("source_order_timestamps_are_midnight", "NOT RUN", "Could not identify an order timestamp/date column."))

    # Read the declared assortment (only 12,000 rows) for exception detection.
    if "store_sku_capacity.csv" in files and "store_sku_capacity.csv" in headers:
        cap_store_col = resolve_column(headers["store_sku_capacity.csv"], "store_id")
        cap_sku_col = resolve_column(headers["store_sku_capacity.csv"], "sku_id")
        active_col = resolve_column(headers["store_sku_capacity.csv"], "active_flag")
        if cap_store_col and cap_sku_col:
            pair_counts: dict[tuple[str, str], int] = defaultdict(int)
            active_counts: dict[str, int] = defaultdict(int)
            for row in _iter_rows(files["store_sku_capacity.csv"]):
                store_id = (row.get(cap_store_col) or "").strip()
                sku_id = (row.get(cap_sku_col) or "").strip()
                active_value = (row.get(active_col) or "").strip().lower() if active_col else ""
                if active_col and active_value not in {"1", "true", "yes", "y", "active"}:
                    continue
                if store_id and sku_id:
                    pair_counts[(store_id, sku_id)] += 1
                    assortment.add((store_id, sku_id))
                    active_counts[store_id] += 1
            duplicate_pairs = sum(1 for value in pair_counts.values() if value > 1)
            checks.append(_check(
                "active_store_sku_assortment_size",
                "PASS" if len(active_counts) == 20 and all(value == 600 for value in active_counts.values()) else "FAIL",
                f"Stores with active assortment rows: {len(active_counts)}; expected 20 stores with 600 rows each.",
                active_skus_per_store=dict(active_counts),
            ))
            checks.append(_check(
                "unique_store_sku_capacity_pairs",
                "PASS" if duplicate_pairs == 0 else "FAIL",
                f"Duplicate store/SKU pairs: {duplicate_pairs:,}.",
                duplicate_pair_count=duplicate_pairs,
            ))
        else:
            checks.append(_check("assortment_pair_index", "NOT RUN", "Could not identify store_id and sku_id in store_sku_capacity.csv."))

    # Validate item references, assortment and aggregate amounts/demand at a small grain.
    if "order_items.csv" not in files or "order_items.csv" not in headers:
        checks.append(_check("order_item_references", "NOT RUN", "order_items.csv is unavailable."))
    else:
        item_headers = headers["order_items.csv"]
        item_order_col = resolve_column(item_headers, "order_id")
        item_store_col = resolve_column(item_headers, "store_id")
        item_sku_col = resolve_column(item_headers, "sku_id")
        qty_col = resolve_column(item_headers, "quantity")
        price_col = resolve_column(item_headers, "unit_price")
        line_total_col = resolve_column(item_headers, "line_total")

        if not item_order_col:
            checks.append(_check("order_item_references", "NOT RUN", "Could not identify order_items.order_id."))
        else:
            unknown_orders = 0
            unknown_skus = 0
            missing_store_refs = 0
            assortment_exceptions = 0
            invalid_quantities = 0
            per_order_item_totals: dict[str, Decimal] = defaultdict(Decimal)
            demand_aggregates: dict[tuple[str, str, str], list[Decimal]] = {}
            can_aggregate = bool(qty_col)
            line_amounts_available = bool(price_col or line_total_col)
            unpriced_item_lines = 0

            for row in _iter_rows(files["order_items.csv"]):
                order_id = (row.get(item_order_col) or "").strip()
                header = order_map.get(order_id)
                if header is None:
                    unknown_orders += 1
                sku_id = (row.get(item_sku_col) or "").strip() if item_sku_col else ""
                if sku_ids and sku_id and sku_id not in sku_ids:
                    unknown_skus += 1

                store_id = (row.get(item_store_col) or "").strip() if item_store_col else ""
                if not store_id and header:
                    store_id = header.get("store_id") or ""
                if not store_id:
                    missing_store_refs += 1
                elif assortment and sku_id and (store_id, sku_id) not in assortment:
                    assortment_exceptions += 1

                if can_aggregate and header is not None:
                    quantity = _decimal(row.get(qty_col))
                    if quantity is None or quantity <= 0:
                        invalid_quantities += 1
                        continue
                    line_amount = _decimal(row.get(line_total_col)) if line_total_col else None
                    if line_amount is None and price_col:
                        unit_price = _decimal(row.get(price_col))
                        line_amount = unit_price * quantity if unit_price is not None else None
                    if line_amount is not None:
                        per_order_item_totals[order_id] += line_amount
                    else:
                        unpriced_item_lines += 1
                    if header.get("date") and store_id and sku_id:
                        key = (header["date"], store_id, sku_id)
                        aggregate = demand_aggregates.setdefault(key, [Decimal("0"), Decimal("0")])
                        aggregate[0] += quantity
                        if line_amount is not None:
                            aggregate[1] += line_amount

            relationship_checks = []
            if order_map:
                relationship_checks.append(("unknown_orders", unknown_orders))
            if sku_ids and item_sku_col:
                relationship_checks.append(("unknown_skus", unknown_skus))
            has_store_references = bool(item_store_col or any(v.get("store_id") for v in order_map.values()))
            if has_store_references:
                relationship_checks.append(("missing_store_refs", missing_store_refs))
            if store_ids and has_store_references:
                unknown_stores = 0
                for row in _iter_rows(files["order_items.csv"]):
                    row_store_id = (row.get(item_store_col) or "").strip() if item_store_col else ""
                    if not row_store_id:
                        row_store_id = order_map.get((row.get(item_order_col) or "").strip(), {}).get("store_id") or ""
                    if row_store_id and row_store_id not in store_ids:
                        unknown_stores += 1
                relationship_checks.append(("unknown_stores", unknown_stores))
            if relationship_checks:
                total_bad = sum(value for _, value in relationship_checks)
                details = ", ".join(f"{name}={value:,}" for name, value in relationship_checks)
                checks.append(_check("order_item_references", "PASS" if total_bad == 0 else "FAIL", details))
            else:
                checks.append(_check("order_item_references", "NOT RUN", "Could not resolve enough header/catalogue key columns."))

            if can_aggregate:
                checks.append(_check(
                    "positive_order_item_quantity",
                    "PASS" if invalid_quantities == 0 else "FAIL",
                    f"Invalid, missing or non-positive item quantities: {invalid_quantities:,}.",
                    invalid_quantity_count=invalid_quantities,
                ))
            else:
                checks.append(_check("positive_order_item_quantity", "NOT RUN", "Could not identify the order item quantity column."))

            if assortment:
                checks.append(_check(
                    "historical_items_outside_declared_assortment",
                    "PASS",
                    f"Detected {assortment_exceptions:,} item rows outside the declared active assortment. This is a documented source exception: retain and flag these rows; do not silently treat them as eligible live assortment.",
                    exception_count=assortment_exceptions,
                ))
            else:
                checks.append(_check("historical_items_outside_declared_assortment", "NOT RUN", "Could not build a store/SKU assortment index from the capacity table."))

            # Reconcile order header totals if both sides expose usable amounts.
            comparable_orders = 0
            mismatched_orders = 0
            if per_order_item_totals and order_map and any(v.get("total") is not None for v in order_map.values()) and unpriced_item_lines == 0:
                for order_id, line_sum in per_order_item_totals.items():
                    header_total = order_map.get(order_id, {}).get("total")
                    if header_total is None:
                        continue
                    comparable_orders += 1
                    if abs(header_total - line_sum) > Decimal("0.02"):
                        mismatched_orders += 1
                checks.append(_check(
                    "order_value_reconciliation",
                    "PASS" if comparable_orders > 0 and mismatched_orders == 0 else ("FAIL" if mismatched_orders else "NOT RUN"),
                    f"Compared {comparable_orders:,} orders; amount mismatches beyond 0.02: {mismatched_orders:,}.",
                    compared_orders=comparable_orders, mismatch_count=mismatched_orders, tolerance="0.02",
                ))
            else:
                checks.append(_check("order_value_reconciliation", "NOT RUN", "Required order total, quantity and unit/line amount columns were not all resolved, or some item lines did not have a usable amount."))

            # Reconcile item aggregates to the supplied daily demand table without loading it all in memory.
            demand_file = files.get("daily_store_sku_demand.csv")
            demand_headers = headers.get("daily_store_sku_demand.csv", [])
            demand_date_col = resolve_column(demand_headers, "demand_date")
            demand_store_col = resolve_column(demand_headers, "store_id")
            demand_sku_col = resolve_column(demand_headers, "sku_id")
            demand_qty_col = resolve_column(demand_headers, "demand_units")
            demand_sales_col = resolve_column(demand_headers, "demand_sales")
            if demand_file and demand_aggregates and all((demand_date_col, demand_store_col, demand_sku_col, demand_qty_col)):
                seen_keys: set[tuple[str, str, str]] = set()
                mismatches = 0
                matched = 0
                for row in _iter_rows(demand_file):
                    key = (
                        _to_date(row.get(demand_date_col)),
                        (row.get(demand_store_col) or "").strip(),
                        (row.get(demand_sku_col) or "").strip(),
                    )
                    if key[0] is None or key not in demand_aggregates:
                        continue
                    seen_keys.add(key)
                    expected = demand_aggregates[key]
                    actual_units = _decimal(row.get(demand_qty_col))
                    actual_sales = _decimal(row.get(demand_sales_col)) if demand_sales_col else None
                    matched += 1
                    if actual_units is None or abs(actual_units - expected[0]) > Decimal("0.000001"):
                        mismatches += 1
                    elif actual_sales is not None and line_amounts_available and abs(actual_sales - expected[1]) > Decimal("0.02"):
                        mismatches += 1
                missing_keys = len(set(demand_aggregates) - seen_keys)
                checks.append(_check(
                    "daily_demand_reconciliation",
                    "PASS" if matched > 0 and mismatches == 0 and missing_keys == 0 else "FAIL",
                    f"Matched {matched:,} date/store/SKU keys; value mismatches={mismatches:,}; item aggregate keys absent from demand file={missing_keys:,}.",
                    matched_keys=matched, mismatch_count=mismatches, missing_keys=missing_keys,
                ))
            else:
                checks.append(_check("daily_demand_reconciliation", "NOT RUN", "Could not resolve matching date/store/SKU/units columns or order-item aggregates. Review CSV headers and ALIASES."))

    critical_failures = [item for item in checks if item["status"] == "FAIL"]
    overall_status = "FAIL" if critical_failures else "PASS"
    summary = {status: sum(1 for item in checks if item["status"] == status)
               for status in ("PASS", "FAIL", "SKIP", "NOT RUN")}
    return {
        "input_root": str(root),
        "overall_status": overall_status,
        "summary": summary,
        "source_files": {name: {"path": str(files[name]), "rows": counts.get(name)} for name in files},
        "checks": checks,
        "known_limitations": KNOWN_LIMITATIONS,
        "interpretation": (
            "PASS means the executed checks passed. Checks marked NOT RUN need column mapping or a later integration target; "
            "they must not be represented as passing. Known assortment mismatches are reported as exceptions, not silently discarded."
        ),
    }


def write_report(report: dict[str, Any], output_path: str | Path) -> Path:
    path = Path(output_path).expanduser().resolve()
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
    return path
