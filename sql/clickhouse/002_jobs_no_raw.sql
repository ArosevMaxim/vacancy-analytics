DROP TABLE IF EXISTS vacancies.jobs;

CREATE TABLE vacancies.jobs
(
    vendor           LowCardinality(String),
    board_slug       String,
    job_id           String,
    record_hash      String,
    first_seen_date  Date,
    last_seen_date   Date,
    changed_date     Nullable(Date),
    removed_date     Nullable(Date),
    synced_at        DateTime
)
ENGINE = ReplacingMergeTree(synced_at)
ORDER BY (vendor, board_slug, job_id);