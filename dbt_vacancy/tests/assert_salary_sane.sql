select tech, seniority, median_min
from {{ ref('mart_salary') }}
where median_min < 10000 or median_min > 1000000