with source as not materialized (
    select * from ods.jobs
    where vendor in (select tenant from {{ ref('workday_tenants') }})
),

disney_identified as (
    select
        *,
        coalesce(
            'req:' || upper(nullif(raw->>'jobReqId', '')),
            'req:' || substring(job_id from '_([0-9]+(?:BR)?)(?:-[0-9]+)?$'),
            board_slug || ':' || job_id
        ) as vacancy_id
    from source
    where vendor = 'disney'
),

disney_latest as (
    select distinct on (vacancy_id)
        *,
        min(first_seen_date) over (partition by vacancy_id) as observed_since
    from disney_identified
    order by vacancy_id, last_seen_date desc,
        (board_slug = 'disney_phenom') desc, board_slug, job_id
),

vacancies as (
    select
        vendor, board_slug, board_slug || ':' || job_id as vacancy_id,
        raw, first_seen_date, last_seen_date, changed_date, removed_date
    from source
    where vendor <> 'disney'

    union all

    select
        vendor, board_slug, vacancy_id,
        raw, observed_since, last_seen_date, changed_date, removed_date
    from disney_latest
),

descriptions as (
    select
        *,
        case when board_slug = 'disney_phenom'
            then coalesce(
                nullif(raw->>'jobDescription', ''),
                nullif(raw->>'description', ''),
                raw->>'descriptionTeaser'
            )
            else raw->>'jobDescription'
        end as description_html
    from vacancies
),

cleaned as (
    select
        *,
        regexp_replace(
            replace(replace(replace(replace(replace(
                description_html,
                '&amp;', '&'), '&nbsp;', ' '), '<br>', E'\n'),
                '</p>', E'\n'), '</li>', E'\n'),
            '<[^>]*>', '', 'g'
        ) as description_text
    from descriptions
)

select
    vendor,
    vendor as company_slug,
    vacancy_id as job_id,
    raw->>'title' as title,
    case when board_slug = 'disney_phenom'
        then raw->>'location'
        else raw->>'locationsText'
    end as city,
    case when board_slug = 'disney_phenom'
        then raw->>'country'
        else raw->'country'->>'descriptor'
    end as country_code,
    null::text as department,
    raw->>'remoteType' as workplace_type,
    description_text as description,
    case when board_slug = 'disney_phenom'
        then left(nullif(raw->>'postedDate', ''), 10)::date
        else (raw->>'startDate')::date
    end as posted_date,
    null::numeric as salary_min,
    null::numeric as salary_max,
    null::text as salary_currency,
    null::text as salary_interval,
    first_seen_date,
    last_seen_date,
    changed_date,
    removed_date
from cleaned