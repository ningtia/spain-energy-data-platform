-- Fails if any (price_type, hour_utc) appears more than once.
select price_type, hour_utc, count(*) as n
from {{ ref('fct_price_hourly') }}
group by price_type, hour_utc
having count(*) > 1
