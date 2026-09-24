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

PAGE_SIZE = 10
HEADERS = {
    "Accept": "application/json",
    "User-Agent": "vacancy-analytics/0.1 (+https://github.com/ArosevMaxim/vacancy-analytics)",
}

TENANTS: dict[str, dict[str, str]] = {
    "nvidia": {
        "base_url": "https://jobs.nvidia.com",
        "domain": "nvidia.com",
        "api": "pcsx",
    },
    "netflix": {
        "base_url": "https://explore.jobs.netflix.net",
        "domain": "netflix.com",
        "api": "apply",
    },
}

API_PATHS = {
    "pcsx": "/api/pcsx/search",
    "apply": "/api/apply/v2/jobs",
}


def search_url(base_url: str, api: str) -> str:
    return f"{base_url}{API_PATHS[api]}"


def get_page(
    client: httpx.Client,
    tenant: dict[str, str],
    start: int,
    retries: int = 2,
    backoff: float = 1.0,
) -> dict[str, Any]:
    api = tenant["api"]
    params: dict[str, str | int] = {
        "domain": tenant["domain"],
        "start": start,
        "num": PAGE_SIZE,
    }
    if api == "pcsx":
        params.update({"query": "", "location": "", "sort_by": "timestamp"})

    last_error = ""
    for attempt in range(retries + 1):
        try:
            response = client.get(search_url(tenant["base_url"], api), params=params)
            if response.status_code == 200:
                payload: dict[str, Any] = response.json()
                if api == "pcsx":
                    data: dict[str, Any] = payload.get("data") or {}
                    return data
                return payload
            last_error = f"HTTP {response.status_code}"
        except httpx.RequestError as exc:
            last_error = f"{type(exc).__name__}: {exc}"
        if attempt < retries:
            time.sleep(backoff * 2**attempt)
    raise RuntimeError(f"Eightfold search failed for {tenant['base_url']}: {last_error}")


def iter_positions(
    client: httpx.Client,
    tenant: dict[str, str],
    pause: float = 0.3,
) -> Iterator[dict[str, Any]]:
    start = 0
    total: int | None = None
    while True:
        data = get_page(client, tenant, start)
        if total is None:
            total = int(data.get("count", 0))
        positions = data.get("positions") or []
        if not positions:
            return
        yield from positions
        start += PAGE_SIZE
        if start >= total:
            return
        time.sleep(pause)


def collect_eightfold(tenant: str, logical_date: date) -> dict[str, int]:
    if tenant not in TENANTS:
        raise ValueError(f"Неизвестный тенант Eightfold: {tenant}")

    config = TENANTS[tenant]
    ingested_at = datetime.now(UTC)
    seen: set[str] = set()
    fetched = 0
    s3 = make_s3_client()

    with httpx.Client(headers=HEADERS, timeout=30.0, follow_redirects=True) as client:
        expected = int(get_page(client, config, 0).get("count", 0))

        def raw_jobs() -> Iterator[RawJob]:
            nonlocal fetched
            for position in iter_positions(client, config):
                fetched += 1
                job_id = str(position.get("id", ""))
                if job_id in seen:
                    continue
                seen.add(job_id)
                yield to_raw_job(tenant, tenant, position, ingested_at, logical_date)

        clear_partition(s3, tenant, logical_date)
        written = write_partition(s3, raw_jobs(), tenant, logical_date)

    if not seen:
        raise RuntimeError(f"Eightfold {tenant} вернул ноль вакансий")

    write_board_statuses(s3, [(tenant, "ok")], tenant, logical_date, ingested_at)

    return {
        "expected": expected,
        "fetched": fetched,
        "unique": len(seen),
        "files": len(written),
        "bytes": sum(size for _, size in written),
    }