from __future__ import annotations

import logging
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

log = logging.getLogger(__name__)

PAGE_SIZE = 10
BROWSER_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0 Safari/537.36"
)
HEADERS = {
    "Accept": "application/json",
    "User-Agent": BROWSER_UA,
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
    "microsoft": {
        "base_url": "https://apply.careers.microsoft.com",
        "domain": "microsoft.com",
        "api": "pcsx",
    },
    "autodesk_eightfold": {
        "base_url": "https://jobs.autodesk.com",
        "domain": "autodesk.com",
        "api": "pcsx",
    },
}

API_PATHS = {
    "pcsx": "/api/pcsx/search",
    "apply": "/api/apply/v2/jobs",
}

DETAILS_PATH = "/api/pcsx/position_details"


def get_details(
    client: httpx.Client,
    tenant: dict[str, str],
    position_id: str,
    retries: int = 2,
    backoff: float = 2.0,
) -> dict[str, Any] | None:
    url = f"{tenant['base_url']}{DETAILS_PATH}"
    params = {"position_id": position_id, "domain": tenant["domain"], "hl": "en"}
    for attempt in range(retries + 1):
        try:
            response = client.get(url, params=params)
            if response.status_code == 200:
                payload: dict[str, Any] = response.json()
                data: dict[str, Any] | None = payload.get("data")
                return data
            if response.status_code == 429:
                time.sleep(backoff * 4 * (attempt + 1))
                continue
        except httpx.RequestError:
            pass
        if attempt < retries:
            time.sleep(backoff * 2**attempt)
    return None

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
            log.info("%s: всего %s вакансий", tenant["domain"], total)
        positions = data.get("positions") or []
        if not positions:
            return
        yield from positions
        start += PAGE_SIZE
        if start >= total:
            return
        if start % 200 == 0:
            log.info("%s: список %s/%s", tenant["domain"], start, total)
        time.sleep(pause)


def collect_eightfold(
    tenant: str,
    logical_date: date,
    with_details: bool = True,
    details_pause: float = 0.5,
) -> dict[str, int]:
    if tenant not in TENANTS:
        raise ValueError(f"Неизвестный тенант Eightfold: {tenant}")

    config = TENANTS[tenant]
    ingested_at = datetime.now(UTC)
    seen: set[str] = set()
    fetched = 0
    enriched = 0
    s3 = make_s3_client()

    with httpx.Client(headers=HEADERS, timeout=30.0, follow_redirects=True) as client:
        expected = int(get_page(client, config, 0).get("count", 0))

        def raw_jobs() -> Iterator[RawJob]:
            nonlocal fetched, enriched
            for position in iter_positions(client, config):
                fetched += 1
                job_id = str(position.get("id", ""))
                if not job_id or job_id in seen:
                    continue
                seen.add(job_id)
                if with_details:
                    details = get_details(client, config, job_id)
                    if details:
                        position = {**position, **details}
                        enriched += 1
                        if enriched % 100 == 0:
                            log.info("%s: описаний %s/%s", config["domain"], enriched, expected)
                    time.sleep(details_pause)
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
        "enriched": enriched,
        "files": len(written),
        "bytes": sum(size for _, size in written),
    }