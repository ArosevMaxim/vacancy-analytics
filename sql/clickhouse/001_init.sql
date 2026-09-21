create table if not exists vacancies.jobs
(
    vendor          LowCardinality(String),
    board_slug      String,
    job_id          String,
    raw             String,
    record_hash     String,
    first_seen_date Date,
    last_seen_date  Date,
    changed_date    Nullable(Date),
    removed_date    Nullable(Date),
    synced_at       DateTime
)
engine = ReplacingMergeTree(synced_at)
order by (vendor, board_slug, job_id);