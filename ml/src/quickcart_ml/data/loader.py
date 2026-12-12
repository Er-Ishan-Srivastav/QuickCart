"""Local data loaders (no dependency on batch/ code)."""
from __future__ import annotations
from pathlib import Path
import numpy as np
import pandas as pd
from ..common.config import data_dir

PANEL_CANDIDATES = ["historical_store_sku_daily_clean.csv", "historical_store_sku_daily_clean.csv.gz",
                    "historical_store_sku_daily.csv.gz", "historical_store_sku_daily.csv"]


def _find(name_list, base: Path) -> Path:
    for n in name_list:
        if (base / n).exists():
            return base / n
    raise FileNotFoundError(f"None of {name_list} found in {base}. Set QUICKCART_DATA_DIR or extract data to data/raw/.")


def load_reference(base=None) -> dict:
    base = Path(base) if base else data_dir()
    rd = lambda n, **k: pd.read_csv(_find([n, n + ".gz"], base), **k)
    return {"stores": rd("dark_stores.csv"), "skus": rd("sku_catalogue.csv"),
            "weather": rd("weather_daily.csv", parse_dates=["dt"]),
            "calendar": rd("festival_calendar.csv", parse_dates=["dt"]),
            "capacity": rd("store_sku_capacity.csv")}


def panel_path(base=None) -> Path:
    return _find(PANEL_CANDIDATES, Path(base) if base else data_dir())


def parse_hour_vectors(series: pd.Series, width: int = 24) -> np.ndarray:
    """'[0,1,...]' strings -> int array [n, width]; validates length."""
    txt = ",".join(series.tolist()).replace("[", "").replace("]", "")
    arr = np.fromstring(txt, sep=",", dtype=np.int32)
    if arr.size != len(series) * width:
        raise ValueError(f"hourly vectors must each hold {width} values (got {arr.size} for {len(series)} rows)")
    return arr.reshape(len(series), width)
