# Demand data dictionary
Source: `historical_store_sku_daily_clean.csv` (24,000 store-SKU pairs x 60 days, synthetic). The panel already carries 24-value hourly sales (`hours_sale`) and hourly stock-status (`hours_stock_status`, 1 = out of stock) vectors, so **no synthetic hourly disaggregation was needed**; the hourly vectors are used directly.

**Target:** estimated uncensored units in the next 240 min = observed hourly sales + the day's `stockout_lost_units` spread evenly over that day's out-of-stock hours (synthetic recovery; observed sales alone are censored). Evaluation is reported against both the recovered and the observed target.

| Feature | Meaning (all use only hours < forecast hour, except day-level context) |
|---|---|
| hour, dow | forecast hour 0-23, day of week (Mon=0) |
| weekend_flag, holiday_flag, festival_flag, activity_flag | calendar context for the forecast day (planned/known in advance) |
| precpt (mm), rain_flag, avg_temperature (C) | weather for the forecast day (forecast/scenario value) |
| discount | price multiplier for that store-SKU-day (1.0 = none) |
| max_on_hand, safety_stock | per-pair capacity limits (units) |
| lag_1h, last_4h, last_24h | units sold in the previous 1 / 4 / 24 hours |
| same_window_1d, same_window_7d_mean | units in the same 4h window 1 day ago / mean of previous 7 days |
| avg_4h_7d | mean 4h sales over the trailing 168 hours |
| stockout_hours_last_4h / _24h, stockout_window_1d | out-of-stock hours in the last 4h / 24h / same window yesterday |
