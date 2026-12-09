select
    date_trunc('month', f.posted_date)::date as posted_month,
    d.tech_name as tech,
    count(distinct f.job_key) as vacancies
from {{ ref('int_vacancy_tech') }} t
join {{ ref('fct_vacancy') }} f on f.job_key = t.job_key
join {{ ref('dim_tech') }} d on d.tech = t.tech
where not f.is_duplicate
  and f.is_tech_role
  and f.posted_date is not null
group by 1, 2