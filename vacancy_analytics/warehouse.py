import os
from datetime import date

import httpx

ODS_FROM_CLICKHOUSE = "ods:5432"

SYNC_JOBS_SQL = """
insert into vacancies.jobs
select
    vendor, board_slug, job_id, raw, record_hash,
    first_seen_date, last_seen_date, changed_date, removed_date,
    now() as synced_at
from postgresql('{host}', '{db}', 'jobs', '{user}', '{password}', 'ods')
where last_seen_date = '{d}' or removed_date = '{d}'
"""


def run_clickhouse(sql: str) -> str:
    response = httpx.post(
        os.environ["CLICKHOUSE_URL"],
        content=sql,
        auth=(os.environ["CLICKHOUSE_USER"], os.environ["CLICKHOUSE_PASSWORD"]),
        timeout=300.0,
    )
    if response.status_code != 200:
        raise RuntimeError(f"ClickHouse {response.status_code}: {response.text}")
    return response.text


def sync_jobs(logical_date: date) -> None:
    run_clickhouse(
        SYNC_JOBS_SQL.format(
            host=ODS_FROM_CLICKHOUSE,
            db=os.environ["ODS_DB"],
            user=os.environ["ODS_USER"],
            password=os.environ["ODS_PASSWORD"],
            d=logical_date.isoformat(),
        )
    )