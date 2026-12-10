-- Risk project: daily spot price and its day-on-day change, for VaR / ES and backtesting.
-- Power prices can be zero or negative, so the log return is null on those days and the
-- absolute change (EUR/MWh) is the primary risk factor.
with spot as (
    select date_day, spot_avg_eur_mwh, spot_max_eur_mwh, is_event_day, temp_c,
        wind_share, renewable_share
    from {{ ref('fct_energy_daily') }}
    where spot_avg_eur_mwh is not null
),

with_prev as (
    select *, lag(spot_avg_eur_mwh) over (order by date_day) as prev_spot_avg_eur_mwh
    from spot
)

select
    date_day,
    spot_avg_eur_mwh,
    prev_spot_avg_eur_mwh,
    spot_avg_eur_mwh - prev_spot_avg_eur_mwh as spot_change_eur_mwh,
    case when spot_avg_eur_mwh > 0 and prev_spot_avg_eur_mwh > 0
        then ln(spot_avg_eur_mwh / prev_spot_avg_eur_mwh) end as spot_log_return,
    spot_max_eur_mwh,
    is_event_day,
    temp_c,
    wind_share,
    renewable_share
from with_prev
where prev_spot_avg_eur_mwh is not null
