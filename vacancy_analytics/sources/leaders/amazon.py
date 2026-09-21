from __future__ import annotations

import time
from collections.abc import Callable, Iterator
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

SEARCH_URL = "https://www.amazon.jobs/en/search.json"
PAGE_SIZE = 100
RESULT_CAP = 10_000
HEADERS = {
    "Accept": "application/json",
    "User-Agent": "vacancy-analytics/0.1 (+https://github.com/ArosevMaxim/vacancy-analytics)",
}

Slice = dict[str, str]


def get_json(
    client: httpx.Client,
    params: dict[str, Any],
    retries: int = 2,
    backoff: float = 1.0,
) -> dict[str, Any]:
    last_error = ""
    for attempt in range(retries + 1):
        try:
            response = client.get(SEARCH_URL, params=params)
            if response.status_code == 200:
                data: dict[str, Any] = response.json()
                return data
            last_error = f"HTTP {response.status_code}"
        except httpx.RequestError as exc:
            last_error = f"{type(exc).__name__}: {exc}"
        if attempt < retries:
            time.sleep(backoff * 2**attempt)
    raise RuntimeError(f"Amazon search failed: {last_error}")


def parse_facet(raw: list[dict[str, int]]) -> dict[str, int]:
    counts: dict[str, int] = {}
    for item in raw:
        counts.update(item)
    return counts


def facet_counts(client: httpx.Client, filters: Slice, facet: str) -> dict[str, int]:
    params: dict[str, Any] = {"base_query": "", **filters, "result_limit": 1, "facets[]": facet}
    data = get_json(client, params)
    return parse_facet(data["facets"][f"{facet}_facet"])


def plan_slices(
    country_counts: dict[str, int],
    state_counts: Callable[[str], dict[str, int]],
) -> list[Slice]:
    slices: list[Slice] = []
    for country, count in sorted(country_counts.items()):
        country_filter = {"normalized_country_code[]": country}
        if count < RESULT_CAP:
            slices.append(country_filter)
            continue
        for state in sorted(state_counts(country)):
            slices.append({**country_filter, "normalized_state_name[]": state})
    return slices


def iter_slice(
    client: httpx.Client,
    filters: Slice,
    pause: float = 0.3,
) -> Iterator[dict[str, Any]]:
    offset = 0
    while True:
        params: dict[str, Any] = {
            "base_query": "",
            **filters,
            "offset": offset,
            "result_limit": PAGE_SIZE,
            "sort": "recent",
        }
        data = get_json(client, params)
        hits = data.get("hits", 0)
        if hits >= RESULT_CAP:
            raise RuntimeError(f"Slice {filters} hits the {RESULT_CAP} cap")
        jobs = data.get("jobs") or []
        yield from jobs
        offset += PAGE_SIZE
        if not jobs or offset >= hits:
            return
        time.sleep(pause)


def collect_amazon(logical_date: date) -> dict[str, int]:
    ingested_at = datetime.now(UTC)
    seen: set[str] = set()
    fetched = 0
    s3 = make_s3_client()

    with httpx.Client(headers=HEADERS, timeout=30.0, follow_redirects=True) as client:
        countries = facet_counts(client, {}, "normalized_country_code")
        slices = plan_slices(
            countries,
            lambda country: facet_counts(
                client, {"normalized_country_code[]": country}, "normalized_state_name"
            ),
        )

        def raw_jobs() -> Iterator[RawJob]:
            nonlocal fetched
            for filters in slices:
                for job in iter_slice(client, filters):
                    fetched += 1
                    job_id = str(job.get("id", ""))
                    if job_id in seen:
                        continue
                    seen.add(job_id)
                    yield to_raw_job("amazon", "amazon", job, ingested_at, logical_date)

        clear_partition(s3, "amazon", logical_date)
        written = write_partition(s3, raw_jobs(), "amazon", logical_date)

    if not seen:
        raise RuntimeError("Amazon returned no jobs")

    write_board_statuses(s3, [("amazon", "ok")], "amazon", logical_date, ingested_at)

    return {
        "slices": len(slices),
        "fetched": fetched,
        "unique": len(seen),
        "country_facet_total": sum(countries.values()),
        "files": len(written),
        "bytes": sum(size for _, size in written),
    }