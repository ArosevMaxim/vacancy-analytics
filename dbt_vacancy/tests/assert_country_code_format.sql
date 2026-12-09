select distinct country_code
from {{ ref('fct_vacancy') }}
where country_code is not null
  and country_code !~ '^[A-Z]{2}$'