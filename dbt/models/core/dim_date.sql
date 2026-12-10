-- One row per calendar day covered by the price series, with Spanish calendar flags.
-- Holidays: national holidays only (seed). Regional holidays and Sunday-to-Monday transfers,
-- which differ by region, are not included.
with bounds as (
    select min(date_local) as first_day, max(date_local) as last_day
    from {{ ref('stg_prices_hourly') }}
),

days as (
    select explode(sequence(first_day, last_day, interval 1 day)) as date_day
    from bounds
),

holidays as (
    select holiday_date, holiday_name from {{ ref('spain_national_holidays') }}
),

events as (
    select d.date_day, concat_ws(',', collect_list(e.event_id)) as event_ids
    from days as d
    inner join {{ ref('market_events') }} as e
        on d.date_day between e.start_date and e.end_date
    group by d.date_day
)

select
    d.date_day,
    year(d.date_day) as year,
    quarter(d.date_day) as quarter,
    month(d.date_day) as month,
    weekofyear(d.date_day) as iso_week,
    extract(dayofweek_iso from d.date_day) as day_of_week_iso,  -- 1 = Monday ... 7 = Sunday
    date_format(d.date_day, 'EEEE') as day_name,
    extract(dayofweek_iso from d.date_day) in (6, 7) as is_weekend,
    h.holiday_date is not null as is_national_holiday,
    h.holiday_name,
    extract(dayofweek_iso from d.date_day) not in (6, 7) and h.holiday_date is null
        as is_working_day,
    e.event_ids is not null as is_event_day,
    e.event_ids
from days as d
left join holidays as h on d.date_day = h.holiday_date
left join events as e on d.date_day = e.date_day
