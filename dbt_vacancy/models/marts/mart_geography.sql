with v as (
    select job_key,
           country_code,
           coalesce(city, 'unknown') as city,
           company,
           is_tech_role,
           is_remote,
           days_open
    from {{ ref('fct_vacancy') }}
    where not is_duplicate
      and country_code is not null
),

agg as (
    select country_code,
           city,
           count(*) as vacancies,
           count(*) filter (where is_tech_role) as tech_vacancies,
           count(distinct company) as companies,
           count(*) filter (where is_remote) as remote_vacancies,
           percentile_cont(0.5) within group (order by days_open) as median_days_open
    from v
    group by grouping sets ((country_code, city), (country_code))
),

tech_rank as (
    select v.country_code,
           v.city,
           n.tech_name,
           row_number() over (
               partition by v.country_code, v.city
               order by count(*) desc, n.tech_name
           ) as rn
    from v
    join {{ ref('int_vacancy_tech') }} t on t.job_key = v.job_key
    join {{ ref('dim_tech') }} n on n.tech = t.tech
    where v.is_tech_role
    group by grouping sets (
        (v.country_code, v.city, n.tech_name),
        (v.country_code, n.tech_name)
    )
),

top_tech as (
    select country_code, city, string_agg(tech_name, ', ' order by rn) as top_tech
    from tech_rank
    where rn <= 5
    group by 1, 2
)

select
    a.country_code,
    coalesce(a.city, 'all') as city,
    a.vacancies,
    a.tech_vacancies,
    round(100.0 * a.tech_vacancies / a.vacancies, 1) as pct_tech,
    a.companies,
    a.remote_vacancies,
    round(100.0 * a.remote_vacancies / a.vacancies, 1) as pct_remote,
    round(a.median_days_open) as median_days_open,
    t.top_tech
from agg a
left join top_tech t
    on t.country_code = a.country_code
   and t.city is not distinct from a.city
where a.vacancies >= 20
order by a.vacancies desc