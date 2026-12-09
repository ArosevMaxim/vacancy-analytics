create schema if not exists ods;

create table if not exists ods.raw_jobs (
    logical_date date        not null,
    vendor       text        not null,
    board_slug   text        not null,
    job_id       text        not null,
    raw          jsonb       not null,
    record_hash  text        generated always as (md5(raw::text)) stored,
    ingested_at  timestamptz not null,
    primary key (logical_date, vendor, board_slug, job_id)
);

create table if not exists ods.board_status (
    logical_date date        not null,
    vendor       text        not null,
    board_slug   text        not null,
    status       text        not null,
    ingested_at  timestamptz not null,
    primary key (logical_date, vendor, board_slug)
);
alter table ods.board_status
    add column if not exists failure_reason text;

create table if not exists ods.jobs (
    vendor          text not null,
    board_slug      text not null,
    job_id          text not null,
    raw             jsonb not null,
    record_hash     text not null,
    first_seen_date date not null,
    last_seen_date  date not null,
    changed_date    date,
    removed_date    date,
    primary key (vendor, board_slug, job_id)
);