from __future__ import annotations

import csv
import io
import os
from collections.abc import Iterator
from contextlib import closing
from datetime import date, timedelta
from typing import TYPE_CHECKING

import psycopg2
import pyarrow.parquet as pq
from psycopg2.extensions import connection

from vacancy_analytics.storage import (
    BOARDS_DATASET,
    JOBS_DATASET,
    RAW_BUCKET,
    list_keys,
    make_s3_client,
    partition_prefix,
)

if TYPE_CHECKING:
    from mypy_boto3_s3.client import S3Client

RAW_JOBS_COLUMNS = ["logical_date", "vendor", "board_slug", "job_id", "raw", "ingested_at"]
BOARD_STATUS_COLUMNS = ["logical_date", "vendor", "board_slug", "status", "ingested_at"]


def connect_ods() -> connection:
    return psycopg2.connect(
        host=os.environ["ODS_HOST"],
        port=int(os.environ["ODS_PORT"]),
        dbname=os.environ["ODS_DB"],
        user=os.environ["ODS_USER"],
        password=os.environ["ODS_PASSWORD"],
    )


def copy_sql(table: str, columns: list[str]) -> str:
    return f"copy {table} ({', '.join(columns)}) from stdin with (format csv)"


def csv_chunks(
    s3: S3Client,
    keys: list[str],
    columns: list[str],
    batch_size: int = 2000,
    bucket: str = RAW_BUCKET,
) -> Iterator[tuple[io.StringIO, int]]:
    for key in keys:
        body = s3.get_object(Bucket=bucket, Key=key)["Body"].read()
        parquet = pq.ParquetFile(io.BytesIO(body))
        for batch in parquet.iter_batches(batch_size=batch_size, columns=columns):
            rows = batch.to_pylist()
            buffer = io.StringIO()
            writer = csv.writer(buffer)
            for row in rows:
                writer.writerow(row[c] for c in columns)
            buffer.seek(0)
            yield buffer, len(rows)


def load_partition(
    conn: connection,
    s3: S3Client,
    vendor: str,
    logical_date: date,
) -> dict[str, int]:
    job_keys = list_keys(s3, partition_prefix(JOBS_DATASET, vendor, logical_date))
    board_keys = list_keys(s3, partition_prefix(BOARDS_DATASET, vendor, logical_date))
    jobs = 0
    boards = 0

    with conn, conn.cursor() as cur:
        for table in ("ods.raw_jobs", "ods.board_status"):
            cur.execute(
                f"delete from {table} where logical_date = %s and vendor = %s",
                (logical_date, vendor),
            )
        for chunk, rows in csv_chunks(s3, job_keys, RAW_JOBS_COLUMNS):
            cur.copy_expert(copy_sql("ods.raw_jobs", RAW_JOBS_COLUMNS), chunk)
            jobs += rows
        for chunk, rows in csv_chunks(s3, board_keys, BOARD_STATUS_COLUMNS):
            cur.copy_expert(copy_sql("ods.board_status", BOARD_STATUS_COLUMNS), chunk)
            boards += rows

    return {"jobs": jobs, "boards": boards}

def load_vendor(vendor: str, logical_date: date) -> dict[str, int]:
    with closing(connect_ods()) as conn:
        return load_partition(conn, make_s3_client(), vendor, logical_date)

DIFF_STATS_SQL = """
select
    count(*) filter (where j.job_id is null),
    count(*) filter (where j.job_id is not null and j.record_hash <> r.record_hash),
    count(*) filter (where j.job_id is not null and j.record_hash = r.record_hash)
from ods.raw_jobs r
left join ods.jobs j
    on j.vendor = r.vendor and j.board_slug = r.board_slug and j.job_id = r.job_id
where r.logical_date = %(d)s and r.vendor = %(v)s
"""

UPSERT_SEEN_SQL = """
insert into ods.jobs as j
    (vendor, board_slug, job_id, raw, record_hash, first_seen_date, last_seen_date)
select vendor, board_slug, job_id, raw, record_hash, logical_date, logical_date
from ods.raw_jobs
where logical_date = %(d)s and vendor = %(v)s
on conflict (vendor, board_slug, job_id) do update set
    raw = excluded.raw,
    record_hash = excluded.record_hash,
    last_seen_date = excluded.last_seen_date,
    changed_date = case
        when j.record_hash <> excluded.record_hash then excluded.last_seen_date
        else j.changed_date
    end,
    removed_date = null
"""

MARK_REMOVED_SQL = """
update ods.jobs j
set removed_date = %(d)s
where j.vendor = %(v)s
  and j.removed_date is null
  and j.last_seen_date < %(d)s
  and exists (
      select 1
      from ods.board_status b
      where b.logical_date = %(d)s
        and b.vendor = j.vendor
        and b.board_slug = j.board_slug
        and b.status = 'ok'
  )
"""


def merge_jobs(conn: connection, vendor: str, logical_date: date) -> dict[str, int]:
    params = {"d": logical_date, "v": vendor}
    with conn, conn.cursor() as cur:
        cur.execute(DIFF_STATS_SQL, params)
        new, changed, unchanged = cur.fetchone() or (0, 0, 0)
        cur.execute(UPSERT_SEEN_SQL, params)
        cur.execute(MARK_REMOVED_SQL, params)
        removed = cur.rowcount
    return {"new": new, "changed": changed, "unchanged": unchanged, "removed": removed}


def merge_vendor(vendor: str, logical_date: date) -> dict[str, int]:
    with closing(connect_ods()) as conn:
        return merge_jobs(conn, vendor, logical_date)

def prune_ods(logical_date: date, keep_days: int = 7) -> dict[str, int]:
    cutoff = logical_date - timedelta(days=keep_days)
    result: dict[str, int] = {}
    with closing(connect_ods()) as conn:
        with conn, conn.cursor() as cur:
            for table in ("ods.raw_jobs", "ods.board_status"):
                cur.execute(f"delete from {table} where logical_date < %s", (cutoff,))
                result[table] = cur.rowcount
    return result