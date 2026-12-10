-- Hourly day-ahead prices. Grain: price_type x hour (UTC). DST days have 23 or 25 rows.
select
    p.price_type,
    p.hour_utc,
    p.hour_local,
    p.date_local as date_day,
    p.hour_of_day_local,
    p.price_eur_mwh,
    p.n_intervals
from {{ ref('stg_prices_hourly') }} as p
