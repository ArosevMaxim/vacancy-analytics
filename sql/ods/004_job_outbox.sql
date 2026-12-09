begin;

create table if not exists ods.job_outbox (
    id uuid primary key,
    aggregatetype text not null,
    aggregateid text not null,
    type text not null check (type in ('opened', 'removed', 'reopened')),
    payload jsonb not null,
    occurred_at timestamptz not null default clock_timestamp()
);

create or replace function ods.write_job_outbox_event()
returns trigger
language plpgsql
as $$
declare
    event_id uuid;
    event_type text;
    snapshot_day date;
begin
    if tg_op = 'INSERT' then
        if new.removed_date is not null then
            return new;
        end if;
        event_type := 'opened';
        snapshot_day := new.first_seen_date;
    elsif old.removed_date is null and new.removed_date is not null then
        event_type := 'removed';
        snapshot_day := new.removed_date;
    elsif old.removed_date is not null
      and new.removed_date is null
      and new.last_seen_date >= old.removed_date then
        event_type := 'reopened';
        snapshot_day := new.last_seen_date;
    else
        return new;
    end if;

    event_id := gen_random_uuid();

    insert into ods.job_outbox (id, aggregatetype, aggregateid, type, payload)
    values (
        event_id,
        'vacancy',
        jsonb_build_array(new.vendor, new.board_slug, new.job_id)::text,
        event_type,
        jsonb_build_object(
            'schema_version', 1,
            'event_id', event_id,
            'event_type', event_type,
            'snapshot_date', snapshot_day,
            'vendor', new.vendor,
            'board_slug', new.board_slug,
            'job_id', new.job_id,
            'first_seen_date', new.first_seen_date,
            'last_seen_date', new.last_seen_date,
            'removed_date', new.removed_date
        )
    );

    return new;
end;
$$;

create or replace trigger jobs_outbox_lifecycle
after insert or update of removed_date on ods.jobs
for each row
execute function ods.write_job_outbox_event();

commit;