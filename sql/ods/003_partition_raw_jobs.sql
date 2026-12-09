begin;

lock table ods.raw_jobs in access exclusive mode;
alter table ods.raw_jobs rename to raw_jobs_unpartitioned;

create table ods.raw_jobs (
    like ods.raw_jobs_unpartitioned including all
) partition by range (logical_date);

create function ods.ensure_raw_jobs_partition(snapshot_day date)
returns void
language plpgsql
as $$
declare
    part_name text := 'raw_jobs_d' || to_char(snapshot_day, 'YYYYMMDD');
begin
    if to_regclass(format('ods.%I', part_name)) is not null then
        return;
    end if;

    perform pg_advisory_xact_lock(
        hashtextextended('ods.raw_jobs:' || snapshot_day::text, 0)
    );

    execute format(
        'create table if not exists ods.%I partition of ods.raw_jobs
         for values from (%L) to (%L)',
        part_name, snapshot_day, snapshot_day + 1
    );
end;
$$;

do $$
declare
    snapshot_day date;
begin
    for snapshot_day in
        select distinct logical_date
        from ods.raw_jobs_unpartitioned
        order by logical_date
    loop
        perform ods.ensure_raw_jobs_partition(snapshot_day);
    end loop;
end;
$$;

insert into ods.raw_jobs (logical_date, vendor, board_slug, job_id, raw, ingested_at)
select logical_date, vendor, board_slug, job_id, raw, ingested_at
from ods.raw_jobs_unpartitioned;

do $$
begin
    if exists (
        select logical_date, vendor, board_slug, job_id, record_hash, ingested_at
        from ods.raw_jobs_unpartitioned
        except
        select logical_date, vendor, board_slug, job_id, record_hash, ingested_at
        from ods.raw_jobs
    ) or exists (
        select logical_date, vendor, board_slug, job_id, record_hash, ingested_at
        from ods.raw_jobs
        except
        select logical_date, vendor, board_slug, job_id, record_hash, ingested_at
        from ods.raw_jobs_unpartitioned
    ) then
        raise exception 'raw_jobs partition migration mismatch';
    end if;
end;
$$;

commit;