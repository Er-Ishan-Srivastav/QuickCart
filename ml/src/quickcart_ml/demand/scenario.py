"""Labelled what-if layer (NOT a learned effect): per-subcategory multipliers on predicted 4-hour units, editable in config/rain_scenario.json."""
from __future__ import annotations
import json
from pathlib import Path
import numpy as np
import pandas as pd
from ..common.config import ARTIFACT_DIR, ML_ROOT

SCENARIO_PATH = ML_ROOT / "config" / "rain_scenario.json"
SKU_MAP_FILE = "sku_subcategory.csv"


def load_scenario(path=None) -> dict:
    cfg = json.loads(Path(path or SCENARIO_PATH).read_text())
    if not isinstance(cfg.get("multipliers"), dict) or any(float(v) < 0 for v in cfg["multipliers"].values()):
        raise ValueError("scenario multipliers must be a dict of non-negative numbers")
    return cfg


def load_sku_map(path=None) -> pd.DataFrame:
    p = Path(path or ARTIFACT_DIR / SKU_MAP_FILE)
    if not p.exists():
        raise FileNotFoundError(f"{p} not found; run `python -m quickcart_ml.cli build-history`")
    return pd.read_csv(p)


def apply_scenario(fc: pd.DataFrame, intensity: float = 1.0, cfg: dict | None = None, sku_map: pd.DataFrame | None = None) -> pd.DataFrame:
    """Returns fc with predicted_units scaled, a `scenario_multiplier` column and model_version suffixed '+<label>'."""
    if not 0 <= float(intensity) <= 1:
        raise ValueError("scenario intensity must be between 0 and 1")
    cfg = cfg or load_scenario(); sku_map = load_sku_map() if sku_map is None else sku_map
    sub = fc[["sku_id"]].merge(sku_map[["sku_id", "subcategory"]].drop_duplicates("sku_id"), on="sku_id", how="left")["subcategory"]
    m = sub.map(cfg["multipliers"]).fillna(cfg.get("default_multiplier", 1.0)).to_numpy(float)
    eff = 1 + (m - 1) * float(intensity)
    out = fc.copy().reset_index(drop=True)
    out["predicted_units"] = np.round(out["predicted_units"].to_numpy(float) * eff, 4)
    out["scenario_multiplier"] = np.round(eff, 3)
    out["model_version"] = out["model_version"].astype(str) + "+" + cfg.get("label", "scenario")
    return out
