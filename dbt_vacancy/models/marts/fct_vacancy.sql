with base as (
    select
        vendor || ':' || company_slug || ':' || job_id as job_key,
        vendor,
        company_slug,
        job_id,
        title,
        city as city_raw,
        country_code as country_raw,
        department,
        workplace_type,
        posted_date,
        salary_min,
        salary_max,
        salary_currency,
        salary_interval,
        first_seen_date,
        last_seen_date,
        changed_date,
        removed_date,
        case
            when length(coalesce(description, '')) >= 200
            then company_slug || ':' || md5(description)
        end as text_key
    from {{ ref('int_vacancies') }}
),

copies as (
    select job_key,
           case
               when text_key is null then 1
               else row_number() over (partition by text_key order by job_key)
           end as copy_no
    from base
),

tech_agg as (
    select job_key, count(*) as tech_count
    from {{ ref('int_vacancy_tech') }}
    group by 1
),

roles as (
    select job_key, role_family, seniority, track
    from {{ ref('int_vacancy_role') }}
),

loc as (
    select job_key, country_code, city, is_remote
    from {{ ref('int_location') }}
)

select
    b.*,
    case
        when b.vendor in ('greenhouse', 'lever', 'ashby') then b.company_slug
        else b.vendor
    end as company,
    c.copy_no > 1 as is_duplicate,
    l.country_code,
    l.city,
    coalesce(l.is_remote, false) as is_remote,
    r.role_family,
    r.seniority,
    coalesce(r.track, 'ic') as track,
    coalesce(t.tech_count, 0) as tech_count,
    coalesce(
        r.role_family in (
            'software', 'data-engineering', 'data-science', 'analytics',
            'ml-ai', 'devops', 'security', 'qa', 'frontend', 'backend',
            'fullstack', 'mobile', 'embedded', 'gamedev', 'architecture'
        )
        or (r.role_family is null and coalesce(t.tech_count, 0) >= 3),
        false
    ) as is_tech_role,
    case
        when b.posted_date is not null
         and b.last_seen_date is not null
         and b.last_seen_date >= b.posted_date
        then b.last_seen_date - b.posted_date
    end as days_open
from base b
join copies c on c.job_key = b.job_key
left join roles r on r.job_key = b.job_key
left join tech_agg t on t.job_key = b.job_key
left join loc l on l.job_key = b.job_key