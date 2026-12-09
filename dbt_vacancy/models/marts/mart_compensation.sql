with base as (
    select
        job_key,
        last_seen_date as snapshot_date,
        vendor,
        company,
        coalesce(nullif(country_code, ''), 'Unknown') as country_code,
        coalesce(nullif(role_family, ''), 'Unclassified') as role_family,
        coalesce(nullif(seniority, ''), 'Unknown') as seniority,
        salary_min,
        salary_max,
        salary_currency,
        case lower(trim(salary_interval))
            when '1 year' then 1
            when 'per-year-salary' then 1
            when '1 month' then 12
            when 'per-month-salary' then 12
            when 'semi-month-salary' then 24
            when 'bi-month-salary' then 6
            when '1 week' then 52
            when 'per-week-salary' then 52
            when '2 week' then 26
            when 'bi-week-salary' then 26
            when '1 day' then 260
            when 'per-day-wage' then 260
            when '1 hour' then 2080
            when 'per-hour-wage' then 2080
        end as annual_multiplier
    from {{ ref('fct_vacancy') }}
    where last_seen_date = (select max(last_seen_date) from {{ ref('fct_vacancy') }})
      and not is_duplicate
      and is_tech_role
),

annual as (
    select
        *,
        salary_min * annual_multiplier as annual_min,
        salary_max * annual_multiplier as annual_max
    from base
),

validated as (
    select
        *,
        salary_currency = 'USD'
            and annual_min between 10000 and 1000000
            and (annual_max is null or annual_max between annual_min and 2000000)
            as valid_usd
    from annual
)

select
    job_key,
    snapshot_date,
    vendor,
    company,
    country_code,
    role_family,
    seniority,
    salary_min is not null as has_reported_salary,
    case when valid_usd then annual_min::bigint end as annual_min_usd,
    case when valid_usd then annual_max::bigint end as annual_max_usd
from validated