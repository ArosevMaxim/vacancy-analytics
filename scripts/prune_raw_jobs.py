from __future__ import annotations

import argparse
import re
from contextlib import closing
from datetime import date, timedelta
from typing import TYPE_CHECKING

from dotenv import load_dotenv
from psycopg2 import sql

from vacancy_analytics.ods import (
    BOARD_STATUS_COLUMNS,
    RAW_JOBS_COLUMNS,
    connect_ods,
    copy_sql,
    csv_chunks,
)
from vacancy_analytics.storage import (
    BOARDS_DATASET,
    JOBS_DATASET,
    list_keys,
    make_s3_client,
    partition_prefix,
)

if TYPE_CHECKING:
    from mypy_boto3_s3.client import S3Client
    from psycopg2.extensions import cursor

JOB_FIELDS = "logical_date, vendor, board_slug, job_id, record_hash"
BOARD_FIELDS = """
logical_date, vendor, board_slug,
case when status = 'suspicious' then 'ok' else status end as status,
ingested_at, failure_reason
"""


def require_match(
    cur: cursor, restored: str, expected: str, day: date, vendor: str, label: str
) -> None:
    cur.execute(
        f"""
        with restored as ({restored}),
             expected as ({expected}),
             extra as (select * from restored except all select * from expected),
             missing as (select * from expected except all select * from restored)
        select (select count(*) from extra), (select count(*) from missing)
        """,
        (day, vendor),
    )
    if cur.fetchone() != (0, 0):
        raise RuntimeError(f"{day} {vendor}: mismatch in {label}")


def verify_partition(cur: cursor, s3: S3Client, day: date, vendor: str, count: int) -> None:
    cur.execute("truncate pg_temp.retention_jobs, pg_temp.retention_boards")
    for dataset, table, columns in (
        (JOBS_DATASET, "pg_temp.retention_jobs", RAW_JOBS_COLUMNS),
        (BOARDS_DATASET, "pg_temp.retention_boards", BOARD_STATUS_COLUMNS),
    ):
        keys = list_keys(s3, partition_prefix(dataset, vendor, day))
        if not keys:
            raise RuntimeError(f"{day} {vendor}: missing MinIO archive for {dataset}")
        for chunk, _ in csv_chunks(s3, keys, columns):
            cur.copy_expert(copy_sql(table, columns), chunk)

    require_match(
        cur,
        f"select {JOB_FIELDS}, ingested_at from pg_temp.retention_jobs",
        f"select {JOB_FIELDS}, ingested_at from ods.raw_jobs where logical_date=%s and vendor=%s",
        day, vendor, "archive jobs",
    )
    require_match(
        cur,
        f"select {JOB_FIELDS} from pg_temp.retention_jobs",
        f"select {JOB_FIELDS} from ods.job_observations where logical_date=%s and vendor=%s",
        day, vendor, "observation history",
    )
    require_match(
        cur,
        f"select {BOARD_FIELDS} from pg_temp.retention_boards",
        f"select {BOARD_FIELDS} from ods.board_status where logical_date=%s and vendor=%s",
        day, vendor, "board statuses",
    )

    cur.execute(
        """
        with counts as (
            select board_slug, count(*) as jobs
            from pg_temp.retention_jobs group by 1
        )
        select coalesce(sum(b.jobs_count), 0), count(*) filter (
            where b.jobs_count is distinct from
                case when b.status in ('ok', 'suspicious') then coalesce(c.jobs, 0) end
        )
        from ods.board_status b left join counts c using (board_slug)
        where b.logical_date = %s and b.vendor = %s
        """,
        (day, vendor),
    )
    if cur.fetchone() != (count, 0):
        raise RuntimeError(f"{day} {vendor}: mismatch in board counts")

def expired_partitions(cur: cursor, cutoff: date) -> list[tuple[date, str]]:
    cur.execute(
        """
        select c.relname, pg_get_expr(c.relpartbound, c.oid)
        from pg_inherits i
        join pg_class c on c.oid = i.inhrelid
        join pg_namespace n on n.oid = c.relnamespace
        where i.inhparent = 'ods.raw_jobs'::regclass
          and n.nspname = 'ods'
        """
    )
    expired: list[tuple[date, str]] = []
    for name, bounds in cur.fetchall():
        match = re.fullmatch(r"raw_jobs_d(\d{4})(\d{2})(\d{2})", name)
        if match is None:
            raise RuntimeError(f"Unexpected raw_jobs partition name: {name}")
        day = date(*map(int, match.groups()))
        expected = f"FOR VALUES FROM ('{day}') TO ('{day + timedelta(days=1)}')"
        if bounds != expected:
            raise RuntimeError(f"Unexpected raw_jobs partition bounds: {name}: {bounds}")
        if day < cutoff:
            expired.append((day, name))
    return sorted(expired)

def main() -> int:
    parser = argparse.ArgumentParser(description="Verify and prune expired ODS raw partitions")
    parser.add_argument("--as-of", type=date.fromisoformat, default=date.today())
    parser.add_argument("--apply", action="store_true", help="Drop verified daily partitions")
    args = parser.parse_args()
    if args.as_of > date.today():
        parser.error("--as-of cannot be in the future")

    cutoff = args.as_of - timedelta(days=1)
    load_dotenv(".env")
    s3 = make_s3_client()
    mode = "APPLY" if args.apply else "DRY RUN"
    print(f"{mode}: verify snapshots older than {cutoff}", flush=True)

    with closing(connect_ods()) as conn, conn, conn.cursor() as cur:
        if args.apply:
            cur.execute("set local lock_timeout = '5s'")
            cur.execute(
                "lock table ods.raw_jobs, ods.board_status, ods.job_observations "
                "in share row exclusive mode"
            )
        else:
            cur.execute("set transaction isolation level repeatable read")

        cur.execute("select relkind from pg_class where oid = 'ods.raw_jobs'::regclass")
        if cur.fetchone() != ("p",):
            raise RuntimeError("Apply migration 003_partition_raw_jobs.sql first")

        cur.execute("set local datestyle = 'ISO, YMD'")
        cur.execute(
            """
            select n.nspname, c.relname, pg_get_expr(c.relpartbound, c.oid)
            from pg_inherits i
            join pg_class c on c.oid = i.inhrelid
            join pg_namespace n on n.oid = c.relnamespace
            where i.inhparent = 'ods.raw_jobs'::regclass
            """
        )

        partitions: list[tuple[date, str]] = []
        for schema, name, bounds in cur.fetchall():
            match = re.fullmatch(r"raw_jobs_d(\d{4})(\d{2})(\d{2})", name)
            if schema != "ods" or match is None:
                raise RuntimeError(f"Unexpected raw_jobs partition: {schema}.{name}")
            day = date(*map(int, match.groups()))
            expected = f"FOR VALUES FROM ('{day}') TO ('{day + timedelta(days=1)}')"
            if bounds != expected:
                raise RuntimeError(f"Unexpected bounds for {name}: {bounds}")
            if day < cutoff:
                partitions.append((day, name))

        if not partitions:
            print("No expired snapshots.")
            return 0

        cur.execute(
            """
            select logical_date, vendor, count(*)
            from ods.raw_jobs where logical_date < %s
            group by 1, 2 order by 1, 2
            """,
            (cutoff,),
        )
        candidates = cur.fetchall()

        cur.execute(
            "create temporary table retention_jobs "
            "(like ods.raw_jobs including generated including indexes) on commit drop"
        )
        cur.execute(
            "create temporary table retention_boards "
            "(like ods.board_status including indexes) on commit drop"
        )
        for day, vendor, count in candidates:
            verify_partition(cur, s3, day, vendor, count)
            print(f"OK {day} {vendor}: {count} jobs", flush=True)

        total = sum(row[2] for row in candidates)
        if args.apply:
            for _, name in sorted(partitions):
                cur.execute(sql.SQL("drop table {}").format(sql.Identifier("ods", name)))

    outcome = "Dropped" if args.apply else "Verified, would drop"
    print(f"{outcome}: {len(partitions)} daily partitions, {total} raw rows.")
    return 0

if __name__ == "__main__":
    raise SystemExit(main())