select date_local, temp_c, n_stations, hdd, cdd
from {{ source('silver', 'weather_national_daily') }}
