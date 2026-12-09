{{ config(severity='warn') }}

with per_vendor as (
    select vendor,
           count(*) as total,
           count(*) filter (
               where length(coalesce(description, '')) < 200
           ) as short_desc
    from {{ ref('int_vacancies') }}
    group by 1
)

select vendor, total, short_desc,
       round(100.0 * short_desc / total, 1) as pct_short
from per_vendor
where total >= 500
  and short_desc::numeric / total > 0.25