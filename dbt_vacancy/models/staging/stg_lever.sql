with source as (
    select * from ods.jobs where vendor = 'lever'
)

select
    vendor,
    board_slug as company_slug,
    job_id,
    raw->>'text' as title,
    raw->'categories'->>'location' as city,
    raw->>'country' as country_code,
    raw->'categories'->>'team' as department,
    raw->>'workplaceType' as workplace_type,
    raw->>'descriptionPlain' as description,
    to_timestamp((raw->>'createdAt')::bigint / 1000)::date as posted_date,
    (raw->'salaryRange'->>'min')::numeric as salary_min,
    (raw->'salaryRange'->>'max')::numeric as salary_max,
    raw->'salaryRange'->>'currency' as salary_currency,
    raw->'salaryRange'->>'interval' as salary_interval,
    first_seen_date,
    last_seen_date,
    changed_date,
    removed_date
from source