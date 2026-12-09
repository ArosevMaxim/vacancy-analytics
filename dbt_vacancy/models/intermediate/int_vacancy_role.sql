{{ config(materialized='table', schema='intermediate') }}

with titles as (
    select vendor || ':' || company_slug || ':' || job_id as job_key,
           lower(coalesce(title, '')) as title
    from {{ ref('int_vacancies') }}
),

patterns as (
    select kind, value, pattern, priority
    from {{ ref('role_patterns') }}
),

hits as (
    select t.job_key,
           p.kind,
           p.value,
           row_number() over (
               partition by t.job_key, p.kind
               order by p.priority desc
           ) as rn
    from titles t
    join patterns p on t.title ~ p.pattern
)

select job_key,
       max(value) filter (where kind = 'family') as role_family,
       max(value) filter (where kind = 'seniority') as seniority,
       max(value) filter (where kind = 'track') as track
from hits
where rn = 1
group by 1
