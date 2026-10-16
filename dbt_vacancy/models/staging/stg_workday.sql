{% set workday_tenants = [
    'adobe', 'analogdevices', 'asml', 'att', 'autodesk', 'broadcom',
    'cadence', 'capitalone', 'cisco', 'crowdstrike', 'disney', 'hp',
    'intel', 'kla', 'logitech', 'lumentum', 'marvell', 'mastercard',
    'micron', 'monolithicpower', 'nxp', 'orange', 'paypal',
    'salesforce', 'tencent', 'visa', 'workday'
] %}

with source as (
    select * from ods.jobs
    where vendor in ({{ "'" ~ workday_tenants | join("','") ~ "'" }})
),

cleaned as (
    select
        *,
        regexp_replace(
            replace(replace(replace(replace(replace(
                raw->>'jobDescription',
                '&amp;', '&'), '&nbsp;', ' '), '<br>', E'\n'),
                '</p>', E'\n'), '</li>', E'\n'),
            '<[^>]*>', '', 'g'
        ) as description_text
    from source
)

select
    vendor,
    vendor as company_slug,
    job_id,
    raw->>'title' as title,
    raw->>'locationsText' as city,
    raw->'country'->>'descriptor' as country_code,
    null::text as department,
    raw->>'remoteType' as workplace_type,
    description_text as description,
    (raw->>'startDate')::date as posted_date,
    null::numeric as salary_min,
    null::numeric as salary_max,
    null::text as salary_currency,
    null::text as salary_interval,
    first_seen_date,
    last_seen_date,
    changed_date,
    removed_date
from cleaned