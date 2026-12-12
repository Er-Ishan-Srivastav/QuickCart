"""Checks the supplied source archive after it has been extracted to data/raw."""

from pathlib import Path

import pytest

from tests.dataset.validator import EXPECTED_ROWS, run_dataset_validation

REPO_ROOT = Path(__file__).resolve().parents[2]
RAW_DIR = REPO_ROOT / "data" / "raw"


@pytest.mark.dataset
@pytest.mark.slow
def test_source_csv_files_and_documented_row_counts() -> None:
    present = any((RAW_DIR / name).is_file() for name in EXPECTED_ROWS) or any(
        path.name in EXPECTED_ROWS for path in RAW_DIR.rglob("*.csv")
    ) if RAW_DIR.exists() else False
    if not present:
        pytest.skip("Source CSVs not found. Extract data/source/dark_store_custom_dataset.zip into data/raw before running dataset tests.")

    report = run_dataset_validation(RAW_DIR)
    critical_checks = [
        check for check in report["checks"]
        if check["name"].startswith("row_count:") or check["name"].startswith("file_exists:")
    ]
    failed = [check for check in critical_checks if check["status"] == "FAIL"]
    assert not failed, "Source file/count validation failed: " + "; ".join(c["details"] for c in failed)

    # Known assortment mismatches are an explicitly reported source exception.
    # They are not silently accepted as eligible live store assortment.
    assortment_checks = [
        check for check in report["checks"]
        if check["name"] == "historical_items_outside_declared_assortment"
    ]
    assert assortment_checks, "The validator must report the assortment check, including NOT RUN when headers are unresolved."
