-- Every full day must have 23, 24 or 25 spot hours (DST). The first and last day may be partial.
with bounds as (
    select min(date_day) as first_day, max(date_day) as last_day
    from {{ ref('fct_energy_daily') }} where spot_hours > 0
)
select d.date_day, d.spot_hours
from {{ ref('fct_energy_daily') }} as d
cross join bounds as b
where d.date_day > b.first_day and d.date_day < b.last_day
  and d.spot_hours not in (23, 24, 25)
