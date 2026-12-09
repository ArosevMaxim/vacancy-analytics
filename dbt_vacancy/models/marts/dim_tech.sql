with canonical as (
    select distinct canonical as tech
    from {{ ref('tech_dictionary') }}
    where category in ('tool', 'language')
)

select
    c.tech,
    case c.tech
        when 'amazon-web-services' then 'aws'
        when 'google-cloud-platform' then 'gcp'
        when 'snowflake-cloud-data-platform' then 'snowflake'
        when 'tableau-api' then 'tableau'
        when 'anthropic' then 'claude'
        when 'python-imaging-library' then 'pillow'
        else c.tech
    end as tech_name,
    d.category,
    d.source,
    d.so_questions
from canonical c
left join {{ ref('tech_dictionary') }} d on d.tag = c.tech