with links as (
    select t.tech,
           t.category,
           f.company_slug,
           f.is_tech_role,
           f.days_open
    from {{ ref('int_vacancy_tech') }} t
    join {{ ref('fct_vacancy') }} f on f.job_key = t.job_key
    where not f.is_duplicate
),

totals as (
    select count(*) as all_vacancies,
           count(*) filter (where is_tech_role) as tech_vacancies,
           count(distinct company_slug) filter (where is_tech_role) as all_companies
    from {{ ref('fct_vacancy') }}
    where not is_duplicate
),

agg as (
    select tech,
           category,
           count(*) as vacancies,
           count(*) filter (where is_tech_role) as vacancies_tech,
           count(distinct company_slug) as companies,
           percentile_cont(0.5) within group (order by days_open) as median_days_open
    from links
    group by 1, 2
)

select
    case a.tech
        when 'amazon-web-services' then 'aws'
        when 'google-cloud-platform' then 'gcp'
        when 'snowflake-cloud-data-platform' then 'snowflake'
        when 'tableau-api' then 'tableau'
        when 'anthropic' then 'claude'
        when 'python-imaging-library' then 'pillow'
        else a.tech
    end as tech,
    a.category,
    d.source,
    a.vacancies,
    round(100.0 * a.vacancies / t.all_vacancies, 2) as pct_all,
    a.vacancies_tech,
    round(100.0 * a.vacancies_tech / t.tech_vacancies, 2) as pct_tech,
    a.companies,
    round(100.0 * a.companies / t.all_companies, 2) as pct_companies,
    round(a.median_days_open) as median_days_open,
    d.so_questions,
    case when a.vacancies_tech >= 100
        then round(d.so_questions::numeric / a.vacancies_tech, 1)
    end as so_per_vacancy
from agg a
cross join totals t
left join {{ ref('tech_dictionary') }} d on d.tag = a.tech
order by a.vacancies_tech desc