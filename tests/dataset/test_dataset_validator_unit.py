"""Fast unit tests for the source-data validation helpers."""

import csv

import pytest

from tests.dataset.validator import _decimal, _is_midnight, _to_date, resolve_column


@pytest.mark.unit
def test_resolve_column_matches_case_and_punctuation() -> None:
    assert resolve_column(["Order ID", "Store ID"], "order_id") == "Order ID"


@pytest.mark.unit
def test_resolve_column_returns_none_when_not_present() -> None:
    assert resolve_column(["sku", "name"], "store_id") is None


@pytest.mark.unit
def test_decimal_handles_numeric_and_invalid_values() -> None:
    assert _decimal("12.50") == _decimal("12.5")
    assert _decimal("not-a-number") is None


@pytest.mark.unit
def test_date_and_midnight_helpers() -> None:
    assert _to_date("2026-12-12T00:00:00") == "2026-12-12"
    assert _is_midnight("2026-12-12T00:00:00") is True
    assert _is_midnight("2026-12-12T12:15:00") is False

@pytest.mark.unit
def test_tiny_dataset_runs_reference_and_value_reconciliations(tmp_path, monkeypatch) -> None:
    """Exercise the streaming validator with a tiny local data sample."""
    from tests.dataset import validator

    rows = {
        "dark_stores.csv": ("store_id\nS1\n"),
        "sku_catalogue.csv": ("sku_id\nSKU1\n"),
        "store_sku_capacity.csv": ("store_id,sku_id,is_active\nS1,SKU1,true\n"),
        "orders.csv": ("order_id,store_id,order_timestamp,order_total\nO1,S1,2026-12-12T00:00:00,10.00\n"),
        "order_items.csv": ("order_id,sku_id,quantity,unit_price\nO1,SKU1,2,5.00\n"),
        "daily_store_sku_demand.csv": ("date,store_id,sku_id,units_sold,gross_sales\n2026-12-12,S1,SKU1,2,10.00\n"),
        "weather_daily.csv": ("date,temp\n2026-12-12,30\n"),
        "festival_calendar.csv": ("date,festival\n2026-12-12,none\n"),
    }
    for filename, content in rows.items():
        (tmp_path / filename).write_text(content, encoding="utf-8")
    (tmp_path / "README_DATA_DICTIONARY.txt").write_text("test dictionary", encoding="utf-8")

    monkeypatch.setattr(validator, "EXPECTED_ROWS", {name: 1 for name in rows})
    report = validator.run_dataset_validation(tmp_path)
    by_name = {item["name"]: item for item in report["checks"]}

    assert by_name["order_item_references"]["status"] == "PASS"
    assert by_name["order_value_reconciliation"]["status"] == "PASS"
    assert by_name["daily_demand_reconciliation"]["status"] == "PASS"
    assert by_name["source_order_timestamps_are_midnight"]["status"] == "PASS"
    assert by_name["historical_items_outside_declared_assortment"]["exception_count"] == 0
