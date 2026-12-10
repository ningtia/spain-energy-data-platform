-- One row per day: demand, daily price statistics, generation mix and national weather.
-- This is the main table for analysis and the base of both marts.
with prices as (
    select
        date_local as date_day,
        avg(case when price_type = 'spot' then price_eur_mwh end) as spot_avg_eur_mwh,
        min(case when price_type = 'spot' then price_eur_mwh end) as spot_min_eur_mwh,
        max(case when price_type = 'spot' then price_eur_mwh end) as spot_max_eur_mwh,
        stddev(case when price_type = 'spot' then price_eur_mwh end) as spot_std_eur_mwh,
        -- Peak = 08:00-19:59 local time
        avg(case when price_type = 'spot' and hour_of_day_local between 8 and 19
            then price_eur_mwh end) as spot_peak_avg_eur_mwh,
        count(case when price_type = 'spot' then 1 end) as spot_hours,
        avg(case when price_type = 'pvpc' then price_eur_mwh end) as pvpc_avg_eur_mwh
    from {{ ref('stg_prices_hourly') }}
    group by date_local
),

generation as (
    select
        date_local as date_day,
        sum(generation_mwh_clipped) as generation_total_mwh,
        sum(case when is_renewable then generation_mwh_clipped else 0 end) as generation_renewable_mwh,
        sum(case when technology = 'Wind' then generation_mwh_clipped else 0 end) as wind_mwh,
        sum(case when technology = 'Solar photovoltaic' then generation_mwh_clipped else 0 end)
            as solar_pv_mwh,
        sum(case when technology = 'Hydro' then generation_mwh_clipped else 0 end) as hydro_mwh,
        sum(case when technology = 'Nuclear' then generation_mwh_clipped else 0 end) as nuclear_mwh,
        sum(case when technology = 'Combined cycle' then generation_mwh_clipped else 0 end)
            as combined_cycle_mwh
    from {{ ref('stg_generation_daily') }}
    group by date_local
)

select
    d.date_day,
    d.day_of_week_iso,
    d.is_weekend,
    d.is_national_holiday,
    d.is_working_day,
    d.is_event_day,
    d.event_ids,

    dem.demand_mwh,

    p.spot_avg_eur_mwh,
    p.spot_min_eur_mwh,
    p.spot_max_eur_mwh,
    p.spot_std_eur_mwh,
    p.spot_peak_avg_eur_mwh,
    p.spot_hours,
    p.pvpc_avg_eur_mwh,

    g.generation_total_mwh,
    g.generation_renewable_mwh,
    g.generation_renewable_mwh / nullif(g.generation_total_mwh, 0) as renewable_share,
    g.wind_mwh / nullif(g.generation_total_mwh, 0) as wind_share,
    g.solar_pv_mwh / nullif(g.generation_total_mwh, 0) as solar_pv_share,
    g.hydro_mwh / nullif(g.generation_total_mwh, 0) as hydro_share,
    g.nuclear_mwh / nullif(g.generation_total_mwh, 0) as nuclear_share,
    g.combined_cycle_mwh / nullif(g.generation_total_mwh, 0) as combined_cycle_share,

    w.temp_c,
    w.hdd,
    w.cdd,
    w.n_stations as weather_n_stations
from {{ ref('dim_date') }} as d
left join {{ ref('stg_demand_daily') }} as dem on d.date_day = dem.date_local
left join prices as p on d.date_day = p.date_day
left join generation as g on d.date_day = g.date_day
left join {{ ref('stg_weather_national_daily') }} as w on d.date_day = w.date_local
