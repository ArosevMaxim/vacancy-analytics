with source as (
    select * from ods.jobs where vendor = 'apple'
)

select
    vendor,
    'apple' as company_slug,
    job_id,
    raw->>'postingTitle' as title,
    raw->'locations'->0->>'name' as city,
    raw->'locations'->0->>'countryName' as country_code,
    raw->'team'->>'teamName' as department,
    case when (raw->>'homeOffice')::boolean then 'remote' else 'onsite' end as workplace_type,
    raw->>'jobSummary' as description,
    (raw->>'postDateInGMT')::date as posted_date,
    null::numeric as salary_min,
    null::numeric as salary_max,
    null::text as salary_currency,
    null::text as salary_interval,
    first_seen_date,
    last_seen_date,
    changed_date,
    removed_date
from source