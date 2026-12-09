from __future__ import annotations

import asyncio
import csv
import logging
import os
import time
from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any
from urllib.parse import unquote

import httpx

from vacancy_analytics.sources.platforms.workday_details import download_details
from vacancy_analytics.storage import (
    JOBS_DATASET,
    RawJob,
    list_keys,
    make_s3_client,
    partition_prefix,
    require_board_partition_layout,
    to_raw_job,
    write_board_partition,
    write_board_statuses,
)

log = logging.getLogger(__name__)

PAGE_SIZE = 20
WORKDAY_DIRECTORY = "dbt_vacancy/seeds/workday_tenants.csv"
BROWSER_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0 Safari/537.36"
)
HEADERS = {
    "Accept": "application/json",
    "Content-Type": "application/json",
    "User-Agent": BROWSER_UA,
}


class WorkdayPageError(RuntimeError):
    def __init__(self, message: str, *, network_error: bool) -> None:
        super().__init__(message)
        self.network_error = network_error


class WorkdayBoardsFailed(RuntimeError):
    """Ни одна доска тенанта не выгружена, статусы сохранены."""


@dataclass(frozen=True)
class WorkdaySite:
    tenant: str
    datacenter: str
    slug: str

    @property
    def base_url(self) -> str:
        host = f"{self.tenant}.{self.datacenter}" if self.datacenter else self.tenant
        return f"https://{host}.myworkdayjobs.com"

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
    network_error = False

    for attempt in range(retries + 1):
        try:
            response = client.post(site.jobs_url, json=body)
            if response.status_code == 200:
                data: dict[str, Any] = response.json()
                return data
            network_error = False
            last_error = f"HTTP {response.status_code}"
            if response.status_code in (404, 410):
                break
        except httpx.RequestError as exc:
            network_error = True
            last_error = f"{type(exc).__name__}: {exc}"

        if attempt < retries:
            time.sleep(backoff * 2**attempt)

    raise WorkdayPageError(
        f"Workday failed for {site.jobs_url}: {last_error}",
        network_error=network_error,
    )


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


@dataclass
class WorkdayProgress:
    statuses: dict[str, str] = field(default_factory=dict)
    failure_reasons: dict[str, str] = field(default_factory=dict)
    retry_slugs: set[str] = field(default_factory=set)


def collect_workday(
    tenant: str,
    directory_path: str,
    logical_date: date,
    with_details: bool = True,
    details_pause: float = 0.5,
    *,
    progress: WorkdayProgress | None = None,
    retry_only: bool = False,
) -> dict[str, int]:
    if retry_only and progress is None:
        raise ValueError("Для повтора нужны результаты первого прохода")

    state = progress if progress is not None else WorkdayProgress()
    sites = load_sites(directory_path, tenant)
    if not sites:
        raise ValueError(f"В справочнике нет тенанта {tenant}")

    s3 = make_s3_client()
    if retry_only:
        selected = [site for site in sites if site.slug in state.retry_slugs]
    else:
        require_board_partition_layout(s3, tenant, logical_date)
        prefix = f"{partition_prefix(JOBS_DATASET, tenant, logical_date)}board="
        suffix = "/jobs.parquet"
        for key in list_keys(s3, prefix):
            if key.endswith(suffix):
                slug = unquote(key.removeprefix(prefix).removesuffix(suffix))
                state.statuses[slug] = "ok"
                state.failure_reasons.pop(slug, None)
                state.retry_slugs.discard(slug)
        selected = [site for site in sites if state.statuses.get(site.slug) != "ok"]

    ingested_at = datetime.now(UTC)
    fetched = 0
    unique = 0
    enriched = 0
    files = 0
    total_bytes = 0

    with httpx.Client(headers=HEADERS, timeout=30.0, follow_redirects=True) as client:
        for site in selected:
            slug = site.slug
            state.retry_slugs.discard(slug)
            try:
                postings = list(iter_site(client, site))
            except WorkdayPageError as exc:
                state.statuses[slug] = "failed"
                state.failure_reasons[slug] = str(exc)
                if exc.network_error:
                    state.retry_slugs.add(slug)
                log.warning("%s/%s: %s", tenant, slug, exc)
                continue

            fetched += len(postings)
            log.info("%s/%s: %s вакансий", tenant, slug, len(postings))

            postings_by_path: dict[str, dict[str, Any]] = {}
            for posting in postings:
                postings_by_path.setdefault(job_key(posting), posting)

            async_details = None
            if with_details and os.getenv("WORKDAY_ASYNC_DETAILS") == "1":
                async_details = asyncio.run(
                    download_details(
                        [site.job_url(path) for path in postings_by_path],
                        HEADERS,
                        interval=details_pause,
                    )
                )

            rows: list[RawJob] = []
            for index, (path, posting) in enumerate(postings_by_path.items()):
                if async_details is not None:
                    details = async_details[index]
                elif with_details:
                    details = get_details(client, site, path)
                    time.sleep(details_pause)
                else:
                    details = None

                if details:
                    posting = {**posting, **details}
                    enriched += 1
                    if enriched % 100 == 0:
                        log.info("%s: описаний %s", tenant, enriched)

                rows.append(to_raw_job(tenant, slug, posting, ingested_at, logical_date, path))

            _, size = write_board_partition(s3, tenant, logical_date, slug, rows)
            unique += len(rows)
            files += 1
            total_bytes += size
            state.statuses[slug] = "ok"
            state.failure_reasons.pop(slug, None)

    write_board_statuses(
        s3,
        sorted(state.statuses.items()),
        tenant,
        logical_date,
        ingested_at,
        failure_reasons=state.failure_reasons,
    )

    ok = sum(status == "ok" for status in state.statuses.values())
    failed = sum(status == "failed" for status in state.statuses.values())
    if not ok:
        raise WorkdayBoardsFailed(f"Workday {tenant}: ни один сайт не ответил")

    return {
        "sites": len(sites),
        "attempted": len(selected),
        "ok": ok,
        "failed": failed,
        "fetched": fetched,
        "unique": unique,
        "enriched": enriched,
        "files": files,
        "bytes": total_bytes,
    }