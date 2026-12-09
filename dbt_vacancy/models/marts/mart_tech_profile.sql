with descriptions as (
    select distinct on (tag)
        tag,
        btrim(excerpt) as description
    from {{ ref('so_tags') }}
    where nullif(btrim(excerpt), '') is not null
    order by tag, length(btrim(excerpt)) desc, btrim(excerpt)
)

select
    d.tech_name as tech,
    coalesce(s.description, 'No description available') as description
from {{ ref('dim_tech') }} d
left join descriptions s on s.tag = d.tech