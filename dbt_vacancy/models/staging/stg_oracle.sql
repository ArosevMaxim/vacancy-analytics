with source as (
    select * from ods.jobs where vendor = 'oracle'
)

select
    vendor,
    'oracle' as company_slug,
    job_id,
    raw->>'Title' as title,
    raw->>'PrimaryLocation' as city,
    raw->>'PrimaryLocationCountry' as country_code,
    null::text as department,
    raw->>'WorkplaceType' as workplace_type,
    raw->>'ShortDescriptionStr' as description,
    (raw->>'PostedDate')::date as posted_date,
    null::numeric as salary_min,
    null::numeric as salary_max,
    null::text as salary_currency,
    null::text as salary_interval,
    first_seen_date,
    last_seen_date,
    changed_date,
    removed_date
from source