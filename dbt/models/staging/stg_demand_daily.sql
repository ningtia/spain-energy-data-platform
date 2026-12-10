select date_local, demand_mwh
from {{ source('silver', 'demand_daily') }}
