"""CLI: python tests/dataset/validate_dataset.py --input data/raw"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

# Support direct execution from the repository root and from any working directory.
REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from tests.dataset.validator import run_dataset_validation, write_report  # noqa: E402


def main() -> int:
    parser = argparse.ArgumentParser(description="Validate QuickCart source CSVs and write a QA report.")
    parser.add_argument("--input", default="data/raw", help="Directory containing extracted source CSV files (default: data/raw).")
    parser.add_argument("--output", default="tests/reports/source_quality.json", help="JSON report output path.")
    args = parser.parse_args()

    report = run_dataset_validation(args.input)
    output = write_report(report, args.output)
    print(json.dumps({"overall_status": report["overall_status"], "summary": report.get("summary", {}), "report": str(output)}, indent=2))
    return 1 if report["overall_status"] == "FAIL" else 0


if __name__ == "__main__":
    raise SystemExit(main())
