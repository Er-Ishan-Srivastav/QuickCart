import numpy as np, pandas as pd
from quickcart_ml.demand.history import History, CONTEXT_COLS


def tiny_history(P=4, D=21, seed=0):
    rng = np.random.default_rng(seed)
    sales = rng.poisson(0.4, (P, D * 24)); stock = (rng.random((P, D * 24)) < 0.05).astype(int)
    pairs = pd.DataFrame({"store_id": ["DS001", "DS001", "DS002", "DS002"][:P], "sku_id": ["SKU0001", "SKU0002", "SKU0001", "SKU0002"][:P],
                          "max_on_hand": 10, "safety_stock": 2})
    dates = pd.date_range("2026-10-13", periods=D)
    ctx = pd.DataFrame(0.0, index=dates, columns=CONTEXT_COLS); ctx["avg_temperature"] = 29.0
    return History(pairs, dates, sales, stock, np.ones((P, D)), ctx)
