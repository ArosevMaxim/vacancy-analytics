with v as (
    select *
    from {{ ref('fct_vacancy') }}
    where not is_duplicate
),

agg as (
    select company,
           min(vendor) as vendor,
           count(*) as vacancies,
           count(*) filter (where is_tech_role) as tech_vacancies,
           count(distinct country_code) as countries,
           count(distinct role_family) as role_families,
           count(*) filter (where salary_min is not null) as with_salary,
           min(posted_date) as first_posted,
           max(posted_date) as last_posted,
           percentile_cont(0.5) within group (order by days_open) as median_days_open
    from v
    group by 1
),

country_rank as (
    select company,
           country_code,
           row_number() over (
               partition by company
               order by count(*) desc, country_code
           ) as rn
    from v
    where country_code is not null
    group by 1, 2
),

company_tech as (
    select v.company,
           n.tech_name,
           row_number() over (
               partition by v.company
               order by count(*) desc, n.tech_name
           ) as rn
    from v
    join {{ ref('int_vacancy_tech') }} t on t.job_key = v.job_key
    join {{ ref('dim_tech') }} n on n.tech = t.tech
    group by 1, 2
),

top_tech as (
    select company, string_agg(tech_name, ', ' order by rn) as top_tech
    from company_tech
    where rn <= 5
    group by 1
)

select
    a.company,
    a.vendor,
    a.vacancies,
    a.tech_vacancies,
    round(100.0 * a.tech_vacancies / a.vacancies, 1) as pct_tech,
    a.tech_vacancies > 0 as hires_tech,
    case
        when a.vacancies >= 500 then '500+'
        when a.vacancies >= 100 then '100-499'
        when a.vacancies >= 20  then '20-99'
        when a.vacancies >= 5   then '5-19'
        else '1-4'
    end as size_bucket,
    c.country_code as main_country,
    a.countries,
    a.role_families,
    round(a.median_days_open) as median_days_open,
    a.with_salary,
    a.first_posted,
    a.last_posted,
    t.top_tech
from agg a
left join country_rank c on c.company = a.company and c.rn = 1
left join top_tech t on t.company = a.company
order by a.vacancies desc