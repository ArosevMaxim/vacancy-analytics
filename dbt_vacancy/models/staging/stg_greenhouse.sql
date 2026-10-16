with source as (
    select * from ods.jobs where vendor = 'greenhouse'
),

cleaned as (
    select
        *,
        regexp_replace(
            replace(replace(replace(replace(replace(
                replace(replace(replace(replace(
                    raw->>'content',
                    '&lt;', '<'), '&gt;', '>'), '&amp;', '&'), '&quot;', '"'),
                    '&#39;', ''''),
                '&nbsp;', ' '), '<br>', E'\n'), '</p>', E'\n'), '</li>', E'\n'),
            '<[^>]*>', '', 'g'
        ) as description_text
    from source
)

select
    vendor,
    board_slug as company_slug,
    job_id,
    raw->>'title' as title,
    raw->'location'->>'name' as city,
    null::text as country_code,
    raw->'departments'->0->>'name' as department,
    null::text as workplace_type,
    description_text as description,
    (raw->>'first_published')::date as posted_date,
    null::numeric as salary_min,
    null::numeric as salary_max,
    null::text as salary_currency,
    null::text as salary_interval,
    first_seen_date,
    last_seen_date,
    changed_date,
    removed_date
from cleaned