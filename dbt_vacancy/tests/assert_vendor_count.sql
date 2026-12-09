select count(distinct vendor) as vendors
from {{ ref('int_vacancies') }}
having count(distinct vendor) < 30