"""Paths and config. Data dir: env QUICKCART_DATA_DIR, else <repo>/data/raw."""
from __future__ import annotations
import copy, json, os
from pathlib import Path

ML_ROOT = Path(__file__).resolve().parents[3]
REPO_ROOT = ML_ROOT.parent
ARTIFACT_DIR = Path(os.environ.get("QUICKCART_ML_ARTIFACTS", ML_ROOT / "artifacts"))
REPORT_DIR = ML_ROOT / "reports"
SEED = 20261212
LOCAL_TZ = "Asia/Kolkata"   # history timestamps are local store time; tz-aware inputs (e.g. UTC 'Z') are converted to this
HORIZON_HOURS = 4
HORIZON_MINUTES = 240

_DEFAULTS = {
    "seed": SEED,
    "eta": {"n_samples": 60000, "holdout_fraction": 0.2, "max_iter": 300},
    "demand": {"min_origin_hour": 168, "train_last_day_exclusive": 38, "val_last_day_exclusive": 44, "eval_last_day_exclusive": 50,
               "n_train": 1200000, "n_val": 200000, "n_test": 400000,
               "max_iter": 250, "learning_rate": 0.08, "max_leaf_nodes": 63},
}


def data_dir() -> Path:
    return Path(os.environ.get("QUICKCART_DATA_DIR", REPO_ROOT / "data" / "raw"))


def load_config() -> dict:
    cfg = copy.deepcopy(_DEFAULTS)
    p = ML_ROOT / "config" / "ml_config.json"
    if p.exists():
        user = json.loads(p.read_text())
        for k, v in user.items():
            if isinstance(v, dict):
                cfg[k].update(v)
            else:
                cfg[k] = v
    return cfg
