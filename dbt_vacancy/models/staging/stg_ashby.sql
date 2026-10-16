with source as (
    select * from ods.jobs where vendor = 'ashby'
),

salary as (
    select
        job_id,
        (comp->>'minValue')::numeric as salary_min,
        (comp->>'maxValue')::numeric as salary_max,
        comp->>'currencyCode' as salary_currency,
        comp->>'interval' as salary_interval
    from source,
         lateral jsonb_array_elements(raw->'compensation'->'summaryComponents') as comp
    where comp->>'compensationType' = 'Salary'
)

select
    s.vendor,
    s.board_slug as company_slug,
    s.job_id,
    s.raw->>'title' as title,
    s.raw->>'location' as city,
    null::text as country_code,
    s.raw->>'department' as department,
    case when (s.raw->>'isRemote')::boolean then 'remote' else 'onsite' end as workplace_type,
    s.raw->>'descriptionPlain' as description,
    (s.raw->>'publishedAt')::date as posted_date,
    sal.salary_min,
    sal.salary_max,
    sal.salary_currency,
    sal.salary_interval,
    s.first_seen_date,
    s.last_seen_date,
    s.changed_date,
    s.removed_date
from source s
left join salary sal on sal.job_id = s.job_id