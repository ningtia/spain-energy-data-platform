-- Generation shares are computed on clipped (non-negative) values, so they must lie in [0, 1].
select date_day, renewable_share
from {{ ref('fct_energy_daily') }}
where renewable_share < 0 or renewable_share > 1.0001
