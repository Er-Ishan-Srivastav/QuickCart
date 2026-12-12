"""QuickCart Team 5 ML package. Public API: predict_eta, forecast_demand, calculate_restock."""
__version__ = "1.0.0"


def predict_eta(features, **kw):
    from .eta.inference import predict_eta as f
    return f(features, **kw)


def forecast_demand(frame, **kw):
    from .demand.forecast import forecast_demand as f
    return f(frame, **kw)


def calculate_restock(forecast, available_stock, safety_stock=0, **kw):
    from .demand.forecast import calculate_restock as f
    return f(forecast, available_stock, safety_stock, **kw)


__all__ = ["predict_eta", "forecast_demand", "calculate_restock"]
