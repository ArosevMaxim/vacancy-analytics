from __future__ import annotations

import csv
import logging
import time
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path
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

PAGE_SIZE = 20
BROWSER_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0 Safari/537.36"
)
HEADERS = {
    "Accept": "application/json",
    "Content-Type": "application/json",
    "User-Agent": BROWSER_UA,
}


@dataclass(frozen=True)
class WorkdaySite:
    tenant: str
    datacenter: str
    slug: str

    @property
    def base_url(self) -> str:
        return f"https://{self.tenant}.{self.datacenter}.myworkdayjobs.com"

    @property
    def jobs_url(self) -> str:
        return f"{self.base_url}/wday/cxs/{self.tenant}/{self.slug}/jobs"

    def job_url(self, external_path: str) -> str:
        path = external_path.lstrip("/")
        return f"{self.base_url}/wday/cxs/{self.tenant}/{self.slug}/{path}"


def load_sites(path: str, tenant: str | None = None) -> list[WorkdaySite]:
    with Path(path).open(encoding="utf-8", newline="") as f:
        sites = [
            WorkdaySite(row["tenant"], row["datacenter"], row["site_slug"])
            for row in csv.DictReader(f)
        ]
    return [s for s in sites if tenant is None or s.tenant == tenant]


def all_tenants(directory_path: str) -> list[str]:
    return sorted({site.tenant for site in load_sites(directory_path)})


def job_key(posting: dict[str, Any]) -> str:
    path = posting.get("externalPath")
    if isinstance(path, str) and path:
        return path
    bullets = posting.get("bulletFields")
    if isinstance(bullets, list) and bullets:
        return str(bullets[0])
    return str(posting.get("title", ""))


def get_page(
    client: httpx.Client,
    site: WorkdaySite,
    offset: int,
    retries: int = 2,
    backoff: float = 1.0,
) -> dict[str, Any]:
    body = {"appliedFacets": {}, "limit": PAGE_SIZE, "offset": offset, "searchText": ""}
    last_error = ""
    for attempt in range(retries + 1):
        try:
            response = client.post(site.jobs_url, json=body)
            if response.status_code == 200:
                data: dict[str, Any] = response.json()
                return data
            last_error = f"HTTP {response.status_code}"
        except httpx.RequestError as exc:
            last_error = f"{type(exc).__name__}: {exc}"
        if attempt < retries:
            time.sleep(backoff * 2**attempt)
    raise RuntimeError(f"Workday failed for {site.jobs_url}: {last_error}")


def get_details(
    client: httpx.Client,
    site: WorkdaySite,
    external_path: str,
    retries: int = 2,
    backoff: float = 2.0,
) -> dict[str, Any] | None:
    url = site.job_url(external_path)
    for attempt in range(retries + 1):
        try:
            response = client.get(url)
            if response.status_code == 200:
                payload: dict[str, Any] = response.json()
                info: dict[str, Any] | None = payload.get("jobPostingInfo")
                return info
            if response.status_code == 404:
                return None
            if response.status_code == 429:
                time.sleep(backoff * 4 * (attempt + 1))
                continue
        except httpx.RequestError:
            pass
        if attempt < retries:
            time.sleep(backoff * 2**attempt)
    return None


def iter_site(
    client: httpx.Client,
    site: WorkdaySite,
    pause: float = 0.4,
) -> Iterator[dict[str, Any]]:
    offset = 0
    total: int | None = None
    while True:
        data = get_page(client, site, offset)
        if total is None:
            total = int(data.get("total", 0))
        postings = data.get("jobPostings") or []
        if not postings:
            return
        yield from postings
        offset += PAGE_SIZE
        if offset >= total:
            return
        time.sleep(pause)


def collect_workday(
    tenant: str,
    directory_path: str,
    logical_date: date,
    with_details: bool = True,
    details_pause: float = 0.5,
) -> dict[str, int]:
    sites = load_sites(directory_path, tenant)
    if not sites:
        raise ValueError(f"В справочнике нет тенанта {tenant}")

    ingested_at = datetime.now(UTC)
    seen: set[str] = set()
    fetched = 0
    enriched = 0
    statuses: list[tuple[str, str]] = []
    s3 = make_s3_client()

    with httpx.Client(headers=HEADERS, timeout=30.0, follow_redirects=True) as client:

        def raw_jobs() -> Iterator[RawJob]:
            nonlocal fetched, enriched
            for site in sites:
                try:
                    postings = list(iter_site(client, site))
                except RuntimeError:
                    statuses.append((site.slug, "failed"))
                    log.warning("%s/%s: сайт не ответил", tenant, site.slug)
                    continue
                statuses.append((site.slug, "ok"))
                log.info("%s/%s: %s вакансий", tenant, site.slug, len(postings))
                for posting in postings:
                    fetched += 1
                    path = job_key(posting)
                    key = f"{site.slug}:{path}"
                    if key in seen:
                        continue
                    seen.add(key)
                    if with_details:
                        details = get_details(client, site, path)
                        if details:
                            posting = {**posting, **details}
                            enriched += 1
                            if enriched % 100 == 0:
                                log.info("%s: описаний %s", tenant, enriched)
                        time.sleep(details_pause)
                    yield to_raw_job(
                        tenant, site.slug, posting, ingested_at, logical_date, path
                    )

        clear_partition(s3, tenant, logical_date)
        written = write_partition(s3, raw_jobs(), tenant, logical_date)

    ok = sum(1 for _, status in statuses if status == "ok")
    if not ok:
        raise RuntimeError(f"Workday {tenant}: ни один сайт не ответил")

    write_board_statuses(s3, statuses, tenant, logical_date, ingested_at)

    return {
        "sites": len(sites),
        "ok": ok,
        "failed": len(statuses) - ok,
        "fetched": fetched,
        "unique": len(seen),
        "enriched": enriched,
        "files": len(written),
        "bytes": sum(size for _, size in written),
    }