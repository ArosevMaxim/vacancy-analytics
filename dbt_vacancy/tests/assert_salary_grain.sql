select tech, seniority, count(*) as rows
from {{ ref('mart_salary') }}
group by 1, 2
having count(*) > 1