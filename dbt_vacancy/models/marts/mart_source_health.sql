with v as (
    select f.vendor,
           f.company,
           f.is_duplicate,
           f.is_tech_role,
           f.country_code,
           f.city,
           f.posted_date,
           f.salary_min,
           f.tech_count,
           f.first_seen_date,
           f.last_seen_date,
           length(coalesce(i.description, '')) as desc_len
    from {{ ref('fct_vacancy') }} f
    join {{ ref('int_vacancies') }} i
        on i.vendor || ':' || i.company_slug || ':' || i.job_id = f.job_key
)

select
    vendor,
    count(*) as vacancies,
    count(*) filter (where not is_duplicate) as unique_vacancies,
    round(100.0 * count(*) filter (where is_duplicate) / count(*), 1) as pct_duplicate,
    count(distinct company) as companies,
    count(*) filter (where is_tech_role) as tech_vacancies,
    round(avg(desc_len)) as avg_desc_len,
    round(100.0 * count(*) filter (where desc_len >= 200) / count(*), 1) as pct_has_desc,
    round(100.0 * count(country_code) / count(*), 1) as pct_country,
    round(100.0 * count(city) / count(*), 1) as pct_city,
    round(100.0 * count(posted_date) / count(*), 1) as pct_posted_date,
    round(100.0 * count(salary_min) / count(*), 1) as pct_salary,
    round(avg(tech_count), 1) as avg_tech_per_vacancy,
    min(first_seen_date) as first_seen,
    max(last_seen_date) as last_seen
from v
group by 1
order by vacancies desc