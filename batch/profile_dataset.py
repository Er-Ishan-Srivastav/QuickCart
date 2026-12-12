"""Profile and reconcile the FreshRetailNet-referenced synthetic data archive."""
import csv,gzip,json
from pathlib import Path
from collections import defaultdict
from services.config import settings

def main():
    root=Path(settings.dataset_dir)
    with open(root/"dataset_manifest.json",encoding="utf-8") as f: manifest=json.load(f)
    totals=defaultdict(int); item_rows=0
    with gzip.open(root/"historical_order_items.csv.gz","rt",encoding="utf-8",newline="") as f:
        for row in csv.DictReader(f): totals[row["order_date"]]+=int(float(row["quantity"])); item_rows+=1
    panel_units=0; panel_rows=0; hourly_bad=0
    with gzip.open(root/"historical_store_sku_daily.csv.gz","rt",encoding="utf-8",newline="") as f:
        for row in csv.DictReader(f):
            panel_rows+=1; panel_units+=int(float(row["sale_amount"]))
            try:
                hourly=json.loads(row["hours_sale"])
                if len(hourly)!=24 or sum(map(int,hourly))!=int(float(row["sale_amount"])): hourly_bad+=1
            except Exception: hourly_bad+=1
    line_units=sum(totals.values())
    report={"dataset":manifest.get("dataset"),"stores":manifest["records"]["dark_stores.csv"],"skus":manifest["records"]["sku_catalogue.csv"],
      "daily_panel_rows":panel_rows,"order_item_rows":item_rows,"daily_panel_units":panel_units,"order_item_units":line_units,
      "unit_reconciliation_passed":panel_units==line_units,"invalid_hourly_vectors":hourly_bad}
    print(json.dumps(report,indent=2))
    if panel_units!=line_units or hourly_bad: raise SystemExit("Dataset validation failed")
if __name__=="__main__": main()
