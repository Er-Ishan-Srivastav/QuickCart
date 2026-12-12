from services.eta import ETAPredictor

def test_eta_fallback_is_bounded():
    p=ETAPredictor().predict({"store_customer_distance_km":2,"item_count":3})
    assert 3 <= p["predicted_delivery_minutes"] <= 45
    assert p["scoring_latency_ms"] >= 0
