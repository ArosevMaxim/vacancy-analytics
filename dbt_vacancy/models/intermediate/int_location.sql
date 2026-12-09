{{ config(materialized='table', schema='intermediate') }}

with src as (
    select vendor || ':' || company_slug || ':' || job_id as job_key,
           nullif(trim(coalesce(city, '')), '') as raw_location,
           nullif(trim(coalesce(country_code, '')), '') as raw_country
    from {{ ref('int_vacancies') }}
),

norm as (
    select job_key,
           raw_country,
           coalesce(raw_location ~* '(remote|work from home|telecommute)', false) as is_remote,
           regexp_replace(
               regexp_replace(coalesce(raw_location, ''), '\([^)]*\)', ' ', 'g'),
               '[[:space:]]+-[[:space:]]+|[>|/]', ',', 'g'
           ) as s
    from src
),

stripped as (
    select job_key, raw_country, is_remote,
           regexp_replace(
               s,
               '\m(remote|hybrid|onsite|office|hq|headquarters|multiple locations|various locations|all locations|[0-9]+ locations)\M',
               '', 'gi'
           ) as s
    from norm
),

cleaned as (
    select job_key, raw_country, is_remote,
           nullif(
               trim(both ' ,-' from
                   regexp_replace(
                       regexp_replace(s, '[[:space:]]+', ' ', 'g'),
                       '([[:space:]]*,[[:space:]]*)+', ',', 'g'
                   )
               ),
               ''
           ) as loc
    from stripped
),

parts as (
    select job_key,
           raw_country,
           is_remote,
           loc,
           lower(trim(regexp_replace(loc, '^.*,', ''))) as tail,
           lower(trim(split_part(loc, ',', 1))) as head
    from cleaned
),

m_country as (
    select lower(raw) as raw, country_code
    from {{ ref('location_map') }} where kind = 'country'
),

m_region as (
    select lower(raw) as raw, country_code
    from {{ ref('location_map') }} where kind = 'region'
),

m_city as (
    select lower(raw) as raw, country_code, nullif(canonical, '') as canonical
    from {{ ref('location_map') }} where kind = 'city'
)

select
    p.job_key,
    coalesce(
        dc.country_code,
        tr.country_code,
        tc.country_code,
        tcity.country_code,
        hc.country_code,
        hr.country_code,
        hcity.country_code
    ) as country_code,
    case when hc.raw is null and hr.raw is null
         then coalesce(hcity.canonical, initcap(p.head))
    end as city,
    p.is_remote,
    p.loc as location_raw
from parts p
left join m_country dc    on dc.raw    = lower(p.raw_country)
left join m_region  tr    on tr.raw    = p.tail
left join m_country tc    on tc.raw    = p.tail
left join m_city    tcity on tcity.raw = p.tail
left join m_country hc    on hc.raw    = p.head
left join m_region  hr    on hr.raw    = p.head
left join m_city    hcity on hcity.raw = p.head