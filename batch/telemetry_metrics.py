"""Persist measured batch Gold and data-quality counts for Saarthi telemetry."""
import json
from datetime import datetime, timezone
from pathlib import Path


def update_batch_metrics(data_lake_dir, section, metrics):
    if section not in {"bronze", "historical", "live"}:
        raise ValueError("section must be 'bronze', 'historical' or 'live'")

    path = Path(data_lake_dir) / "gold" / "_quickcart_batch_metrics.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        document = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError, TypeError):
        document = {}

    document[section] = metrics
    document["updated_at"] = datetime.now(timezone.utc).isoformat()
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(document, indent=2), encoding="utf-8")
    temporary.replace(path)
    return path
