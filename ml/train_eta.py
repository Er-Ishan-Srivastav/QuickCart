"""Train an ETA regressor on explicitly synthetic delivery-time labels."""
from pathlib import Path
import numpy as np, joblib
from sklearn.ensemble import HistGradientBoostingRegressor
from sklearn.model_selection import train_test_split
from sklearn.metrics import mean_absolute_error,mean_squared_error,r2_score
from services.config import settings

def main():
    rng=np.random.default_rng(20261212); n=120_000
    distance=rng.uniform(.2,8,n); rider_distance=rng.uniform(0,3,n); items=rng.integers(1,7,n); qty=rng.integers(items,16,n)
    queue=rng.poisson(2,n); rain=rng.choice([0,0,0,1,4,8,15],n); hour=rng.integers(0,24,n)
    traffic=np.where((hour>=8)&(hour<=11),1.6,1.0)+np.where((hour>=17)&(hour<=21),2.2,0)
    y=3.0+distance*2.2+rider_distance*1.1+items*.17+qty*.08+queue*.72+rain*.16+traffic+rng.normal(0,1.2,n)
    x=np.column_stack([distance,rider_distance,items,qty,queue,rain,hour])
    xtr,xte,ytr,yte=train_test_split(x,y,test_size=.2,random_state=42)
    model=HistGradientBoostingRegressor(max_iter=180,max_leaf_nodes=25,learning_rate=.08,l2_regularization=1.0,random_state=42).fit(xtr,ytr)
    pred=model.predict(xte); print({"mae_synthetic_minutes":round(mean_absolute_error(yte,pred),3),"rmse_synthetic_minutes":round(mean_squared_error(yte,pred)**.5,3),"r2_synthetic":round(r2_score(yte,pred),4)})
    metrics = {
        "version": "synthetic-hgb-v1",
        "train_rows": int(len(xtr)),
        "test_rows": int(len(xte)),
        "mae_synthetic_minutes": round(mean_absolute_error(yte, pred), 4),
        "rmse_synthetic_minutes": round(mean_squared_error(yte, pred) ** 0.5, 4),
        "r2_synthetic": round(r2_score(yte, pred), 4),
        "label_provenance": "synthetic simulator labels; not measured delivery outcomes",
    }
    out=Path(settings.model_dir); out.mkdir(parents=True,exist_ok=True); joblib.dump(model,out/"eta_model.joblib")
    (out/"eta_model_metadata.json").write_text(__import__("json").dumps(metrics, indent=2),encoding="utf-8")
    print(__import__("json").dumps(metrics, indent=2))
if __name__=="__main__": main()
