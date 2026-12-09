{{ config(
    materialized='table',
    schema='intermediate',
    pre_hook="set work_mem = '64MB'"
) }}

with alias as (
    select alias_norm, canonical, category, word_count
    from {{ ref('int_tech_alias') }}
    where word_count <= 3
),

seq as (
    select job_key,
           ord,
           word,
           lead(word) over w as word2,
           lead(ord) over w as ord2,
           lead(word, 2) over w as word3,
           lead(ord, 2) over w as ord3
    from {{ ref('int_job_tokens') }}
    window w as (partition by job_key order by ord)
),

phrases as (
    select job_key, word as phrase
    from seq

    union all

    select job_key, word || ' ' || word2
    from seq
    where ord2 = ord + 1

    union all

    select job_key, word || ' ' || word2 || ' ' || word3
    from seq
    where ord2 = ord + 1 and ord3 = ord + 2
)

select p.job_key,
       a.canonical as tech,
       a.category,
       count(*) as mentions
from phrases p
join alias a on a.alias_norm = p.phrase
group by 1, 2, 3