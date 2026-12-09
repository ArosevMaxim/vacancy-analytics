with source as (
    select * from ods.jobs where vendor = 'lever'
),

lists as (
    select
        s.board_slug,
        s.job_id,
        string_agg(
            coalesce(item->>'text', '') || ' ' ||
            regexp_replace(coalesce(item->>'content', ''), '<[^>]*>', ' ', 'g'),
            ' '
        ) as lists_text
    from source s
    cross join lateral jsonb_array_elements(
        case when jsonb_typeof(s.raw->'lists') = 'array'
             then s.raw->'lists'
             else '[]'::jsonb end
    ) as item
    group by 1, 2
)

select
    s.vendor,
    s.board_slug as company_slug,
    s.job_id,
    s.raw->>'text' as title,
    s.raw->'categories'->>'location' as city,
    s.raw->>'country' as country_code,
    s.raw->'categories'->>'team' as department,
    s.raw->>'workplaceType' as workplace_type,
    trim(regexp_replace(
        replace(replace(replace(replace(replace(replace(
            coalesce(s.raw->>'descriptionPlain', '') || ' ' ||
            coalesce(l.lists_text, '') || ' ' ||
            coalesce(s.raw->>'additionalPlain', ''),
        '&nbsp;', ' '), '&lt;', '<'), '&gt;', '>'),
        '&quot;', '"'), '&#39;', ''''), '&amp;', '&'),
    '\s+', ' ', 'g')) as description,
    to_timestamp((s.raw->>'createdAt')::bigint / 1000)::date as posted_date,
    (s.raw->'salaryRange'->>'min')::numeric as salary_min,
    (s.raw->'salaryRange'->>'max')::numeric as salary_max,
    s.raw->'salaryRange'->>'currency' as salary_currency,
    s.raw->'salaryRange'->>'interval' as salary_interval,
    s.first_seen_date,
    s.last_seen_date,
    s.changed_date,
    s.removed_date
from source s
left join lists l
    on l.board_slug = s.board_slug
   and l.job_id = s.job_id