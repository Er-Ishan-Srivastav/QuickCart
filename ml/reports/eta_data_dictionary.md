# ETA data dictionary (SYNTHETIC labels)
Target `delivery_minutes` = delivered_at - order_placed_at. The source data has no delivery timestamps, so labels come from the rule in `eta/synthetic.py`, calibrated to the 10-minute promise (mean ~8.4 min; ~80% of dry-weather orders <= 10 min):
`pick = 1 + 0.25*items + 0.04*qty + 0.15*queue*(complexity/3)`; `speed = 24 km/h * (1 - min(0.35, 0.03*rain_mm)) * 0.9 in peak hours (12-14, 18-21)`; `total = (pick + 60*(dist+rider_dist)/speed + 1) * lognormal(0, 0.10)`.
Training ranges: customer distance 0.2-3.5 km, rider distance mostly 0.1-0.9 km, basket ~1-10 items.

| Feature | Unit | Allowed range | Meaning |
|---|---|---|---|
| distance_store_to_customer_km | km | 0-20 | store to customer (use `haversine_km`) |
| rider_to_store_km | km | 0-15 | rider availability proxy |
| distinct_items | count | 1-50 | distinct SKUs in basket |
| total_quantity | units | 1-200 | total units |
| store_active_orders | count | 0-100 | orders in pick/pack queue |
| rainfall_mm | mm/day | 0-150 | rain / scenario value |
| order_hour | hour | 0-23 | local hour placed |
| day_of_week | index | 0-6 | Monday=0 |
| pick_complexity | score | 1-5 | picking/packing difficulty |

No IDs are used as numeric features. Out-of-range or missing values raise `ValueError`.
