select job_key, count(*) as rows
from {{ ref('mart_compensation') }}
group by job_key
having job_key is null or count(*) > 1