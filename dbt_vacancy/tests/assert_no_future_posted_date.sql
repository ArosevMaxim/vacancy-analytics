select vendor, count(*) as bad_rows
from {{ ref('int_vacancies') }}
where posted_date > current_date
group by 1