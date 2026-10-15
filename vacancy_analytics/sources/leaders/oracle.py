from __future__ import annotations

import time
from collections.abc import Iterator
from datetime import UTC, date, datetime
from typing import Any

import httpx

from vacancy_analytics.storage import (
    RawJob,
    clear_partition,
    make_s3_client,
    to_raw_job,
    write_board_statuses,
    write_partition,
)

BASE_URL = "https://eeho.fa.us2.oraclecloud.com/hcmRestApi/resources/latest/recruitingCEJobRequisitions"
SITE_NUMBER = "CX_45001"
PAGE_SIZE = 200
EXPAND = (
    "requisitionList.workLocation,requisitionList.otherWorkLocations,"
    "requisitionList.secondaryLocations,flexFieldsFacet.values,"
    "requisitionList.requisitionFlexFields"
)
FACETS = (
    "WORK_LOCATIONS;WORKPLACE_TYPES;TITLES;CATEGORIES;"
    "ORGANIZATIONS;POSTING_DATES;FLEX_FIELDS;LOCATIONS"
)
BROWSER_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0 Safari/537.36"
)
HEADERS = {
    "Accept": "application/json",
    "User-Agent": BROWSER_UA,
    "Ora-Irc-Language": "en",
    "Referer": "https://careers.oracle.com/",
}


def build_url(offset: int, limit: int = PAGE_SIZE) -> str:
    finder = (
        f"findReqs;siteNumber={SITE_NUMBER},facetsList={FACETS},"
        f"limit={limit},sortBy=POSTING_DATES_DESC,offset={offset}"
    )
    return f"{BASE_URL}?onlyData=true&expand={EXPAND}&finder={finder}"


def get_page(
    client: httpx.Client,
    offset: int,
    retries: int = 2,
    backoff: float = 1.0,
) -> dict[str, Any]:
    last_error = ""
    for attempt in range(retries + 1):
        try:
            response = client.get(build_url(offset))
            if response.status_code == 200:
                payload: dict[str, Any] = response.json()
                items = payload.get("items") or []
                first: dict[str, Any] = items[0] if items else {}
                return first
            last_error = f"HTTP {response.status_code}"
        except httpx.RequestError as exc:
            last_error = f"{type(exc).__name__}: {exc}"
        if attempt < retries:
            time.sleep(backoff * 2**attempt)
    raise RuntimeError(f"Oracle search failed at offset {offset}: {last_error}")


def iter_requisitions(client: httpx.Client, pause: float = 0.5) -> Iterator[dict[str, Any]]:
    offset = 0
    total: int | None = None
    while True:
        data = get_page(client, offset)
        if total is None:
            total = int(data.get("TotalJobsCount", 0))
        requisitions = data.get("requisitionList") or []
        if not requisitions:
            return
        yield from requisitions
        offset += PAGE_SIZE
        if offset >= total:
            return
        time.sleep(pause)


def collect_oracle(logical_date: date) -> dict[str, int]:
    ingested_at = datetime.now(UTC)
    seen: set[str] = set()
    fetched = 0
    s3 = make_s3_client()

    with httpx.Client(headers=HEADERS, timeout=60.0, follow_redirects=True) as client:
        expected = int(get_page(client, 0).get("TotalJobsCount", 0))

        def raw_jobs() -> Iterator[RawJob]:
            nonlocal fetched
            for requisition in iter_requisitions(client):
                fetched += 1
                job_id = str(requisition.get("Id", ""))
                if not job_id or job_id in seen:
                    continue
                seen.add(job_id)
                yield to_raw_job(
                    "oracle", "oracle", requisition, ingested_at, logical_date, job_id
                )

        clear_partition(s3, "oracle", logical_date)
        written = write_partition(s3, raw_jobs(), "oracle", logical_date)

    if not seen:
        raise RuntimeError("Oracle вернул ноль вакансий")

    write_board_statuses(s3, [("oracle", "ok")], "oracle", logical_date, ingested_at)

    return {
        "expected": expected,
        "fetched": fetched,
        "unique": len(seen),
        "files": len(written),
        "bytes": sum(size for _, size in written),
    }