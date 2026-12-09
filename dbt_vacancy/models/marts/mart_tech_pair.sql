with links as (
    select t.job_key, t.tech, f.company_slug
    from {{ ref('int_vacancy_tech') }} t
    join {{ ref('fct_vacancy') }} f on f.job_key = t.job_key
    where f.is_tech_role
      and not f.is_duplicate
      and f.tech_count between 2 and 25
),

totals as (
    select count(distinct job_key) as jobs
    from links
),

solo as (
    select tech, count(*) as vacancies
    from links
    group by 1
),

pairs as (
    select a.tech as tech_a,
           b.tech as tech_b,
           count(*) as together,
           count(distinct a.company_slug) as companies_together
    from links a
    join links b
        on b.job_key = a.job_key
       and b.tech <> a.tech
    group by 1, 2
)

select
    na.tech_name as tech_a,
    nb.tech_name as tech_b,
    p.together,
    p.companies_together,
    sa.vacancies as vacancies_a,
    round(100.0 * p.together / sa.vacancies, 1) as pct_of_a,
    round(
        (p.together::numeric / t.jobs)
        / ((sa.vacancies::numeric / t.jobs) * (sb.vacancies::numeric / t.jobs)),
    2) as lift
from pairs p
join solo sa on sa.tech = p.tech_a
join solo sb on sb.tech = p.tech_b
join {{ ref('dim_tech') }} na on na.tech = p.tech_a
join {{ ref('dim_tech') }} nb on nb.tech = p.tech_b
cross join totals t
where p.together >= 30
order by p.together desc