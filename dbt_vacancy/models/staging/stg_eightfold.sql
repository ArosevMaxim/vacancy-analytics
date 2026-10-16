with source as (
    select * from ods.jobs where vendor in ('nvidia', 'netflix', 'microsoft')
),

cleaned as (
    select
        *,
        regexp_replace(
            replace(replace(replace(replace(
                raw->>'jobDescription',
                '&amp;', '&'), '&nbsp;', ' '), '<br>', E'\n'), '</p>', E'\n'),
            '<[^>]*>', '', 'g'
        ) as description_text
    from source
)

select
    vendor,
    vendor as company_slug,
    job_id,
    raw->>'name' as title,
    raw->'locations'->>0 as city,
    null::text as country_code,
    raw->>'department' as department,
    raw->>'workLocationOption' as workplace_type,
    description_text as description,
    to_timestamp(nullif((raw->>'postedTs')::numeric, 0))::date as posted_date,
    null::numeric as salary_min,
    null::numeric as salary_max,
    null::text as salary_currency,
    null::text as salary_interval,
    first_seen_date,
    last_seen_date,
    changed_date,
    removed_date
from cleaned