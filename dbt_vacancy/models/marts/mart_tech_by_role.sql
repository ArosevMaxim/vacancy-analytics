with links as (
    select t.tech,
           f.role_family,
           coalesce(f.seniority, 'unknown') as seniority,
           f.company_slug
    from {{ ref('int_vacancy_tech') }} t
    join {{ ref('fct_vacancy') }} f on f.job_key = t.job_key
    where not f.is_duplicate
      and f.is_tech_role
      and f.role_family is not null
),

base_roles as (
    select role_family,
           coalesce(seniority, 'unknown') as seniority
    from {{ ref('fct_vacancy') }}
    where not is_duplicate
      and is_tech_role
      and role_family is not null
),

role_totals as (
    select role_family, seniority, count(*) as role_vacancies
    from base_roles
    group by grouping sets ((role_family, seniority), (role_family))
),

agg as (
    select tech,
           role_family,
           seniority,
           count(*) as vacancies,
           count(distinct company_slug) as companies
    from links
    group by grouping sets ((tech, role_family, seniority), (tech, role_family))
)

select
    n.tech_name as tech,
    n.category,
    a.role_family,
    coalesce(a.seniority, 'all') as seniority,
    a.vacancies,
    a.companies,
    r.role_vacancies,
    round(100.0 * a.vacancies / r.role_vacancies, 1) as pct_of_role,
    row_number() over (
        partition by a.role_family, a.seniority
        order by a.vacancies desc
    ) as rank_in_role
from agg a
join role_totals r
    on r.role_family = a.role_family
   and r.seniority is not distinct from a.seniority
join {{ ref('dim_tech') }} n on n.tech = a.tech
where a.vacancies >= 10