with base as (
    select f.job_key,
           f.company,
           coalesce(f.seniority, 'unknown') as seniority,
           f.salary_min,
           f.salary_max,
           case lower(f.salary_interval)
               when '1 year'             then 1
               when 'per-year-salary'    then 1
               when '1 month'            then 12
               when 'per-month-salary'   then 12
               when 'semi-month-salary'  then 24
               when 'bi-month-salary'    then 6
               when '1 week'             then 52
               when 'per-week-salary'    then 52
               when '2 week'             then 26
               when 'bi-week-salary'     then 26
               when '1 day'              then 260
               when 'per-day-wage'       then 260
               when '1 hour'             then 2080
               when 'per-hour-wage'      then 2080
           end as mult
    from {{ ref('fct_vacancy') }} f
    where not f.is_duplicate
      and f.is_tech_role
      and f.salary_min is not null
      and f.salary_currency = 'USD'
),

annual as (
    select job_key,
           company,
           seniority,
           salary_min * mult as annual_min,
           salary_max * mult as annual_max
    from base
    where mult is not null
),

filtered as (
    select *
    from annual
    where annual_min between 10000 and 1000000
      and (annual_max is null or annual_max between annual_min and 2000000)
),

links as (
    select f.job_key,
           f.company,
           f.seniority,
           f.annual_min,
           f.annual_max,
           n.tech_name
    from filtered f
    join {{ ref('int_vacancy_tech') }} t on t.job_key = f.job_key
    join {{ ref('dim_tech') }} n on n.tech = t.tech
)

select
    coalesce(tech_name, 'all') as tech,
    coalesce(seniority, 'all') as seniority,
    count(*) as vacancies,
    count(distinct company) as companies,
    percentile_cont(0.25) within group (order by annual_min)::bigint as p25,
    percentile_cont(0.50) within group (order by annual_min)::bigint as median_min,
    percentile_cont(0.75) within group (order by annual_min)::bigint as p75,
    percentile_cont(0.50) within group (order by annual_max)::bigint as median_max
from links
group by grouping sets ((tech_name, seniority), (tech_name), (seniority), ())
having count(*) >= 20
order by vacancies desc