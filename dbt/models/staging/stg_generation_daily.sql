select date_local, technology, is_renewable, generation_mwh, generation_mwh_clipped
from {{ source('silver', 'generation_daily') }}
