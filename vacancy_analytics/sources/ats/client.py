import threading
import time
from collections.abc import Iterator, Sequence
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
from typing import Any

import httpx

BOARD_URLS: dict[str, str] = {
    "greenhouse": "https://boards-api.greenhouse.io/v1/boards/{slug}/jobs?content=true",
    "lever": "https://api.lever.co/v0/postings/{slug}?mode=json",
    "ashby": "https://api.ashbyhq.com/posting-api/job-board/{slug}?includeCompensation=true",
}


class RateLimiter:
    def __init__(self, calls_per_second: float) -> None:
        self._min_interval = 1.0 / calls_per_second
        self._lock = threading.Lock()
        self._next_allowed = 0.0

    def acquire(self) -> None:
        with self._lock:
            now = time.monotonic()
            wait = self._next_allowed - now
            if wait > 0:
                time.sleep(wait)
                now += wait
            self._next_allowed = now + self._min_interval


def build_url(vendor: str, slug: str) -> str:
    if vendor not in BOARD_URLS:
        raise ValueError(f"Неизвестный вендор ATS: {vendor}")
    return BOARD_URLS[vendor].format(slug=slug)


def extract_jobs(vendor: str, payload: Any) -> list[dict[str, Any]]:
    if vendor == "lever":
        return payload if isinstance(payload, list) else []
    if isinstance(payload, dict):
        jobs = payload.get("jobs")
        return jobs if isinstance(jobs, list) else []
    return []


@dataclass(frozen=True)
class BoardResult:
    vendor: str
    slug: str
    status: str  # "ok" | "not_found" | "failed"
    jobs: list[dict[str, Any]] = field(default_factory=list)
    error: str | None = None


def fetch_board(
    client: httpx.Client,
    vendor: str,
    slug: str,
    retries: int = 2,
    backoff: float = 1.0,
) -> BoardResult:
    url = build_url(vendor, slug)
    last_error: str | None = None

    for attempt in range(retries + 1):
        try:
            response = client.get(url)
        except httpx.RequestError as exc:
            last_error = f"{type(exc).__name__}: {exc}"
        else:
            if response.status_code == 404:
                return BoardResult(vendor, slug, "not_found")
            if response.status_code == 200:
                try:
                    payload = response.json()
                except ValueError:
                    return BoardResult(vendor, slug, "failed", error="невалидный JSON")
                return BoardResult(vendor, slug, "ok", extract_jobs(vendor, payload))
            last_error = f"HTTP {response.status_code}"

        if attempt < retries:
            time.sleep(backoff * 2**attempt)

    return BoardResult(vendor, slug, "failed", error=last_error)


def fetch_boards(
    client: httpx.Client,
    boards: Sequence[tuple[str, str]],
    workers: int = 8,
    calls_per_second: float = 4.0,
) -> Iterator[BoardResult]:
    limiters = {vendor: RateLimiter(calls_per_second) for vendor in BOARD_URLS}

    def task(vendor: str, slug: str) -> BoardResult:
        limiters[vendor].acquire()
        return fetch_board(client, vendor, slug)

    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = [pool.submit(task, vendor, slug) for vendor, slug in boards]
        for future in as_completed(futures):
            yield future.result()
