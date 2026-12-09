CREATE TABLE IF NOT EXISTS vacancies.job_events_store
(
    event_id        UUID,
    schema_version  UInt16,
    event_type      LowCardinality(String),
    snapshot_date   Date,
    vendor          LowCardinality(String),
    board_slug      String,
    job_id          String,
    first_seen_date Date,
    last_seen_date  Date,
    removed_date    Nullable(Date)
)
ENGINE = ReplacingMergeTree
ORDER BY event_id;

CREATE TABLE IF NOT EXISTS vacancies.job_events_kafka AS vacancies.job_events_store
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka:9092',
    kafka_topic_list = 'outbox.event.vacancy',
    kafka_group_name = 'clickhouse-vacancy-outbox',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 1;

CREATE MATERIALIZED VIEW IF NOT EXISTS vacancies.job_events_ingest
TO vacancies.job_events_store AS
SELECT *
FROM vacancies.job_events_kafka;

CREATE VIEW IF NOT EXISTS vacancies.job_events AS
SELECT *
FROM vacancies.job_events_store FINAL;