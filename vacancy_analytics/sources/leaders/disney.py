from __future__ import annotations

import json
import time
from datetime import UTC, date, datetime
from typing import Any
from urllib.parse import quote

import httpx

from vacancy_analytics.storage import (
    RawJob,
    build_object_key,
    make_s3_client,
    to_raw_job,
    write_board_statuses,
    write_parquet,
)

VENDOR = "disney"
BOARD = "disney_phenom"
BASE_URL = "https://join.disneycareers.com/global/en"
PAGE_SIZE = 10
HEADERS = {"Accept": "text/html", "User-Agent": "Mozilla/5.0"}


def read_ddo(response: httpx.Response) -> dict[str, Any]:
    response.raise_for_status()
    _, marker, payload = response.text.partition("phApp.ddo = ")
    if not marker:
        raise RuntimeError(f"Disney: данные вакансий отсутствуют в {response.url}")

    data, _ = json.JSONDecoder().raw_decode(payload.lstrip())
    if not isinstance(data, dict):
        raise RuntimeError(f"Disney: неожиданный формат данных в {response.url}")
    return data


def search_page(
    client: httpx.Client, offset: int
) -> tuple[int, list[dict[str, Any]]]:
    response = client.get(
        f"{BASE_URL}/search-results",
        params={"from": offset, "s": 1},
    )
    search = read_ddo(response)["eagerLoadRefineSearch"]
    return int(search["totalHits"]), search["data"]["jobs"]


def fetch_jobs(client: httpx.Client) -> list[dict[str, Any]]:
    total, jobs = search_page(client, 0)
    if total <= 0 or not jobs:
        raise RuntimeError("Disney: поиск вернул пустой список")

    for offset in range(PAGE_SIZE, total, PAGE_SIZE):
        time.sleep(0.25)
        page_total, page_jobs = search_page(client, offset)
        expected = min(PAGE_SIZE, total - offset)
        if page_total != total or len(page_jobs) != expected:
            raise RuntimeError(f"Disney: выдача изменилась при чтении страницы {offset}")
        jobs.extend(page_jobs)

    requisitions = {str(job.get("reqId") or "").strip().upper() for job in jobs}
    if "" in requisitions or len(jobs) != total or len(requisitions) != total:
        raise RuntimeError(f"Disney: ожидали {total} уникальных заявок, получили {len(jobs)}")
    return jobs


def fetch_details(
    client: httpx.Client, job_sequence: str
) -> dict[str, Any]:
    response = client.get(f"{BASE_URL}/job/{quote(job_sequence, safe='')}")
    if response.status_code in (404, 410):
        return {}
    return read_ddo(response)["jobDetail"]["data"]["job"]


def collect_disney(
    logical_date: date, *, with_details: bool = True
) -> dict[str, int]:
    ingested_at = datetime.now(UTC)
    rows: list[RawJob] = []
    enriched = 0

    with httpx.Client(
        headers=HEADERS,
        timeout=30,
        follow_redirects=True,
        transport=httpx.HTTPTransport(retries=2),
    ) as client:
        for listing in fetch_jobs(client):
            requisition = str(listing["reqId"]).strip().upper()
            details = {}
            if with_details and listing.get("jobSeqNo"):
                time.sleep(0.35)
                details = fetch_details(client, listing["jobSeqNo"])
                enriched += bool(details)

            raw = {**listing, **details, "jobReqId": requisition}
            rows.append(
                to_raw_job(VENDOR, BOARD, raw, ingested_at, logical_date, requisition)
            )

    s3 = make_s3_client()
    size = write_parquet(s3, rows, build_object_key(VENDOR, logical_date))
    write_board_statuses(s3, [(BOARD, "ok")], VENDOR, logical_date, ingested_at)
    return {"fetched": len(rows), "enriched": enriched, "files": 1, "bytes": size}