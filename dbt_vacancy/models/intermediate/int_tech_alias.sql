{{ config(materialized='table', schema='intermediate') }}

with dict as (
    select tag, canonical, category, so_questions
    from {{ ref('tech_dictionary') }}
    where category in ('tool', 'language')
),

synonyms as (
    select s.from_tag as tag, d.canonical, d.category, d.so_questions
    from {{ ref('so_tag_synonyms') }} s
    join dict d on d.tag = s.to_tag
),

base as (
    select tag, canonical, category, so_questions from dict
    union all
    select tag, canonical, category, so_questions from synonyms
),

variants as (
    select canonical, category, so_questions, tag as alias
    from base

    union all

    select canonical, category, so_questions,
           replace(replace(replace(tag, '-', ''), '_', ''), '.', '')
    from base
    where tag ~ '[-_.]' and left(tag, 1) !~ '[-_.]'

    union all

    select canonical, category, so_questions, replace(tag, '.', ' ')
    from base
    where tag like '%.%' and left(tag, 1) <> '.'
),

normalized as (
    select canonical, category, so_questions,
           trim(regexp_replace(lower(alias), '[^a-z0-9+#.]+', ' ', 'g')) as alias_norm
    from variants
),

counted as (
    select canonical, category, so_questions, alias_norm,
           array_length(string_to_array(alias_norm, ' '), 1) as word_count
    from normalized
    where alias_norm <> ''
),

ranked as (
    select canonical, category, alias_norm, word_count,
           row_number() over (
               partition by alias_norm
               order by so_questions desc, canonical
           ) as rn
    from counted
),

overrides as (
    select lower(trim(action)) as action,
           lower(trim(alias)) as alias,
           nullif(lower(trim(canonical)), '') as canonical
    from {{ ref('tech_alias_overrides') }}
),

added as (
    select o.alias as alias_norm,
           o.canonical,
           d.category,
           array_length(string_to_array(o.alias, ' '), 1) as word_count
    from overrides o
    join dict d on d.tag = o.canonical
    where o.action = 'add'
)

select alias_norm, canonical, category, word_count
from ranked
where rn = 1
  and alias_norm not in (select alias from overrides where action = 'block')

union

select alias_norm, canonical, category, word_count
from added