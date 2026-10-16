{{ config(materialized='table', schema='intermediate') }}

{% set sources = [
    'stg_lever', 'stg_ashby', 'stg_greenhouse', 'stg_workday',
    'stg_amazon', 'stg_apple', 'stg_oracle', 'stg_eightfold'
] %}

{% for src in sources %}
select * from {{ ref(src) }}
{% if not loop.last %}union all{% endif %}
{% endfor %}