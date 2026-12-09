{{ config(materialized='table', schema='intermediate') }}

with vocab as (
    select distinct w.word
    from {{ ref('int_tech_alias') }} a
    cross join lateral unnest(string_to_array(a.alias_norm, ' ')) as w(word)
),

jobs as (
    select vendor || ':' || company_slug || ':' || job_id as job_key,
           regexp_replace(
               lower(coalesce(title, '') || ' ' || coalesce(description, '')),
               '[^a-z0-9+#.]+', ' ', 'g'
           ) as haystack
    from {{ ref('int_vacancies') }}
),

tokens as (
    select j.job_key,
           t.ord::int as ord,
           rtrim(t.word, '.') as word
    from jobs j
    cross join lateral unnest(string_to_array(j.haystack, ' '))
         with ordinality as t(word, ord)
)

select t.job_key, t.ord, t.word
from tokens t
join vocab v on v.word = t.word