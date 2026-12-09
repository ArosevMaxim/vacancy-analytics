begin;

create table if not exists ods.job_observations (
    logical_date date not null,
    vendor text not null,
    board_slug text not null,
    job_id text not null,
    record_hash text not null,
    primary key (logical_date, vendor, board_slug, job_id)
);

alter table ods.board_status
    add column if not exists jobs_count bigint check (jobs_count >= 0);

insert into ods.job_observations (logical_date, vendor, board_slug, job_id, record_hash)
select logical_date, vendor, board_slug, job_id, record_hash
from ods.raw_jobs
on conflict (logical_date, vendor, board_slug, job_id) do nothing;

with board_counts as (
    select logical_date, vendor, board_slug, count(*) as jobs_count
    from ods.raw_jobs
    group by 1, 2, 3
),
available_partitions as (
    select distinct logical_date, vendor
    from board_counts
),
known_counts as (
    select b.logical_date, b.vendor, b.board_slug, coalesce(c.jobs_count, 0) as jobs_count
    from ods.board_status b
    join available_partitions p using (logical_date, vendor)
    left join board_counts c using (logical_date, vendor, board_slug)
    where b.status in ('ok', 'suspicious') and b.jobs_count is null
)
update ods.board_status b
set jobs_count = k.jobs_count
from known_counts k
where (b.logical_date, b.vendor, b.board_slug) = (k.logical_date, k.vendor, k.board_slug);

commit;