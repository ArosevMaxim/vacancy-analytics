import json
import logging
import os
from contextlib import closing
from datetime import UTC, date, datetime

import httpx

log = logging.getLogger(__name__)

CHUNK = 20000

SELECT_SQL = """
select vendor, board_slug, job_id, record_hash,
       first_seen_date, last_seen_date, changed_date, removed_date
from ods.jobs
where vendor = %s and (last_seen_date = %s or removed_date = %s)
order by job_id
"""

INSERT_SQL = (
    "insert into vacancies.jobs "
    "(vendor, board_slug, job_id, record_hash, first_seen_date, "
    "last_seen_date, changed_date, removed_date, synced_at) "
    "format JSONEachRow"
)


def run_clickhouse(sql: str) -> str:
    response = httpx.post(
        os.environ["CLICKHOUSE_URL"],
        content=sql.encode("utf-8"),
        auth=(os.environ["CLICKHOUSE_USER"], os.environ["CLICKHOUSE_PASSWORD"]),
        timeout=httpx.Timeout(connect=10.0, read=300.0, write=300.0, pool=10.0),
        trust_env=False,
    )
    if response.status_code != 200:
        raise RuntimeError(f"ClickHouse {response.status_code}: {response.text[:2000]}")
    return response.text

def verify_bi_snapshot(logical_date: date) -> None:
    from vacancy_analytics.ods import connect_ods

    with closing(connect_ods()) as conn, conn.cursor() as cur:
        conn.set_session(readonly=True)
        cur.execute(
            """
            SELECT vendor, count(*)
            FROM ods.jobs
            WHERE last_seen_date = %s
            GROUP BY vendor
            """,
            (logical_date,),
        )
        expected: dict[str, int] = dict(cur.fetchall())

    if not expected:
        raise RuntimeError(f"В ODS нет вакансий, наблюдавшихся {logical_date}")

    response = run_clickhouse(
        "SELECT vendor, count() FROM vacancy_marts.fct_vacancy "
        f"WHERE last_seen_date = toDate('{logical_date.isoformat()}') "
        "GROUP BY vendor FORMAT TSV"
    )
    actual = {}
    for line in response.splitlines():
        vendor, count = line.split("\t")
        actual[vendor] = int(count)

    if expected != actual:
        differences = {
            vendor: (expected.get(vendor, 0), actual.get(vendor, 0))
            for vendor in sorted(expected.keys() | actual.keys())
            if expected.get(vendor) != actual.get(vendor)
        }
        raise RuntimeError(f"Расхождения за {logical_date} (ODS, ClickHouse): {differences}")

    log.info(
        "Витрина Superset за %s проверена: %d вакансий, %d источников",
        logical_date,
        sum(actual.values()),
        len(actual),
    )

def list_vendors() -> list[str]:
    from vacancy_analytics.ods import connect_ods

    with closing(connect_ods()) as conn, conn.cursor() as cur:
        cur.execute("select distinct vendor from ods.jobs order by 1")
        return [row[0] for row in cur.fetchall()]


def sync_vendor(vendor: str, logical_date: date) -> int:
    from vacancy_analytics.ods import connect_ods

    synced_at = datetime.now(UTC).strftime("%Y-%m-%d %H:%M:%S")
    total = 0

    with closing(connect_ods()) as conn:
        with conn.cursor(name=f"sync_{vendor}") as cur:
            cur.itersize = CHUNK
            cur.execute(SELECT_SQL, (vendor, logical_date, logical_date))

            batch: list[str] = []
            for row in cur:
                record = {
                    "vendor": row[0],
                    "board_slug": row[1],
                    "job_id": row[2],
                    "record_hash": row[3],
                    "first_seen_date": row[4].isoformat(),
                    "last_seen_date": row[5].isoformat(),
                    "changed_date": row[6].isoformat() if row[6] else None,
                    "removed_date": row[7].isoformat() if row[7] else None,
                    "synced_at": synced_at,
                }
                batch.append(json.dumps(record, ensure_ascii=False))

                if len(batch) >= CHUNK:
                    run_clickhouse(INSERT_SQL + "\n" + "\n".join(batch))
                    total += len(batch)
                    batch = []

            if batch:
                run_clickhouse(INSERT_SQL + "\n" + "\n".join(batch))
                total += len(batch)

    return total


def sync_jobs(logical_date: date, vendors: list[str] | None = None) -> None:
    if vendors is None:
        vendors = list_vendors()
    for vendor in vendors:
        rows = sync_vendor(vendor, logical_date)
        log.info("%s: синхронизировано %s строк", vendor, rows)