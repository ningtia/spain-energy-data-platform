select
    price_type,
    hour_utc,
    ts_local as hour_local,
    date_local,
    hour(ts_local) as hour_of_day_local,
    price_eur_mwh,
    n_intervals
from {{ source('silver', 'prices_hourly') }}
