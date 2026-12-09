select country_code, city, count(*) as rows
from {{ ref('mart_geography') }}
group by 1, 2
having count(*) > 1