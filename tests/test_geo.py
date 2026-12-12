from services.geo import haversine_km

def test_haversine_same_point(): assert haversine_km(19.0,72.0,19.0,72.0)==0

def test_haversine_positive(): assert haversine_km(19.0,72.0,19.1,72.1)>0
