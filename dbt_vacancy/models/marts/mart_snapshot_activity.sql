with snapshot_dates as (
    select distinct logical_date
    from ods.job_observations
),

first_observations as (
    select logical_date,
           vendor,
           board_slug,
           min(logical_date) over (
               partition by vendor, board_slug, job_id
           ) as first_seen_date
    from ods.job_observations
),

comparable_boards as (
    select b.vendor, b.board_slug
    from ods.board_status b
    join snapshot_dates s using (logical_date)
    where b.status = 'ok'
    group by b.vendor, b.board_slug
    having count(*) = (select count(*) from snapshot_dates)
)

select
    o.logical_date as snapshot_date,
    o.logical_date::text as snapshot_label,
    o.vendor,
    count(*) as observed_vacancies,
    count(*) filter (where c.vendor is not null) as comparable_vacancies,
    count(*) filter (where o.first_seen_date = o.logical_date) as first_seen_vacancies,
    count(*) filter (where o.first_seen_date < o.logical_date) as seen_before_vacancies
from first_observations o
left join comparable_boards c using (vendor, board_slug)
group by o.logical_date, o.vendor