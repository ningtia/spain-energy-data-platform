-- Forecasting project: one row per day, target = demand_mwh.
-- Lag features only use days before the target day, so they are known at forecast time.
-- Weather is observed, not forecast (see README limitation).
with daily as (
    select * from {{ ref('fct_energy_daily') }}
)

select
    date_day,
    demand_mwh,

    lag(demand_mwh, 1) over (order by date_day) as demand_lag_1d,
    lag(demand_mwh, 7) over (order by date_day) as demand_lag_7d,
    avg(demand_mwh) over (order by date_day rows between 7 preceding and 1 preceding)
        as demand_avg_prev_7d,

    temp_c,
    hdd,
    cdd,

    month(date_day) as month,
    day_of_week_iso,
    is_weekend,
    is_national_holiday,
    is_working_day,
    is_event_day,

    renewable_share,
    spot_avg_eur_mwh
from daily
where demand_mwh is not null
