with source as (
    select * from ods.jobs where vendor = 'amazon'
)

select
    vendor,
    'amazon' as company_slug,
    job_id,
    raw->>'title' as title,
    raw->>'city' as city,
    raw->>'country_code' as country_code,
    raw->>'job_category' as department,
    raw->>'job_schedule_type' as workplace_type,
    concat_ws(
        E'\n',
        raw->>'description',
        raw->>'basic_qualifications',
        raw->>'preferred_qualifications'
    ) as description,
    (raw->>'posted_date')::date as posted_date,
    null::numeric as salary_min,
    null::numeric as salary_max,
    null::text as salary_currency,
    null::text as salary_interval,
    first_seen_date,
    last_seen_date,
    changed_date,
    removed_date
from source