select job_key, annual_min_usd, annual_max_usd
from {{ ref('mart_compensation') }}
where annual_min_usd not between 10000 and 1000000
   or (
       annual_max_usd is not null
       and (
           annual_min_usd is null
           or annual_max_usd not between annual_min_usd and 2000000
       )
   )