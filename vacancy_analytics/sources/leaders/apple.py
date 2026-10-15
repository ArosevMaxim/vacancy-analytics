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

SEARCH_PAGE = "https://jobs.apple.com/en-us/search"
SEARCH_API = "https://jobs.apple.com/api/v1/search"
PAGE_SIZE = 20
BROWSER_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0 Safari/537.36"
)
HEADERS = {
    "Accept": "application/json",
    "Content-Type": "application/json",
    "User-Agent": BROWSER_UA,
    "Referer": SEARCH_PAGE,
}


def build_body(page: int) -> dict[str, Any]:
    return {
        "filters": {},
        "page": page,
        "query": "",
        "sort": "",
        "locale": "en-us",
        "format": {"longDate": "MMMM D, YYYY", "mediumDate": "MMM D, YYYY"},
    }


def get_page(
    client: httpx.Client,
    page: int,
    retries: int = 2,
    backoff: float = 1.0,
) -> dict[str, Any]:
    last_error = ""
    for attempt in range(retries + 1):
        try:
            response = client.post(SEARCH_API, json=build_body(page))
            if response.status_code == 200:
                payload: dict[str, Any] = response.json()
                result: dict[str, Any] = payload.get("res") or {}
                return result
            last_error = f"HTTP {response.status_code}"
        except httpx.RequestError as exc:
            last_error = f"{type(exc).__name__}: {exc}"
        if attempt < retries:
            time.sleep(backoff * 2**attempt)
    raise RuntimeError(f"Apple search failed on page {page}: {last_error}")


def iter_positions(client: httpx.Client, pause: float = 0.3) -> Iterator[dict[str, Any]]:
    page = 1
    total: int | None = None
    seen_pages = 0
    while True:
        data = get_page(client, page)
        if total is None:
            total = int(data.get("totalRecords", 0))
        results = data.get("searchResults") or []
        if not results:
            return
        yield from results
        seen_pages += len(results)
        page += 1
        if seen_pages >= total:
            return
        time.sleep(pause)


def collect_apple(logical_date: date) -> dict[str, int]:
    ingested_at = datetime.now(UTC)
    seen: set[str] = set()
    fetched = 0
    s3 = make_s3_client()

    with httpx.Client(headers=HEADERS, timeout=30.0, follow_redirects=True) as client:
        client.get(SEARCH_PAGE)
        expected = int(get_page(client, 1).get("totalRecords", 0))

        def raw_jobs() -> Iterator[RawJob]:
            nonlocal fetched
            for position in iter_positions(client):
                fetched += 1
                job_id = str(position.get("positionId", ""))
                if not job_id or job_id in seen:
                    continue
                seen.add(job_id)
                yield to_raw_job(
                    "apple", "apple", position, ingested_at, logical_date, job_id
                )

        clear_partition(s3, "apple", logical_date)
        written = write_partition(s3, raw_jobs(), "apple", logical_date)

    if not seen:
        raise RuntimeError("Apple вернул ноль вакансий")

    write_board_statuses(s3, [("apple", "ok")], "apple", logical_date, ingested_at)

    return {
        "expected": expected,
        "fetched": fetched,
        "unique": len(seen),
        "files": len(written),
        "bytes": sum(size for _, size in written),
    }