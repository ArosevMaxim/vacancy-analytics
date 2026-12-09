from __future__ import annotations

import asyncio
import logging
from collections import Counter
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from typing import Any

import httpx

log = logging.getLogger(__name__)
MAX_COOLDOWN = 60.0


def retry_after(value: str | None, fallback: float) -> float:
    if value is None:
        return fallback
    if value.isascii() and value.isdecimal():
        return float(value)
    try:
        until = parsedate_to_datetime(value)
    except (TypeError, ValueError, OverflowError):
        return fallback
    if until.tzinfo is None:
        until = until.replace(tzinfo=UTC)
    return max(0.0, (until - datetime.now(UTC)).total_seconds())


async def download_details(
    urls: list[str], headers: dict[str, str], *, interval: float = 0.5
) -> list[dict[str, Any] | None]:
    concurrency = 3
    in_flight = asyncio.Semaphore(concurrency)
    pacing = asyncio.Lock()
    loop = asyncio.get_running_loop()
    next_start = loop.time()
    suspended = False
    failures: Counter[str] = Counter()
    limits = httpx.Limits(max_connections=concurrency, max_keepalive_connections=concurrency)

    async def wait_for_slot() -> bool:
        nonlocal next_start
        async with pacing:
            while not suspended:
                delay = next_start - loop.time()
                if delay <= 0:
                    next_start = loop.time() + interval
                    return True
                await asyncio.sleep(delay)
            return False

    async with httpx.AsyncClient(
        headers=headers, timeout=30, follow_redirects=True, limits=limits
    ) as client:

        async def fetch(url: str) -> dict[str, Any] | None:
            nonlocal next_start, suspended
            last_error = "not attempted"

            async with in_flight:
                for attempt in range(3):
                    if not await wait_for_slot():
                        last_error = "stopped after Retry-After"
                        break

                    try:
                        response = await client.get(url)
                    except httpx.RequestError as exc:
                        last_error = type(exc).__name__
                    else:
                        status = response.status_code
                        last_error = f"HTTP {status}"
                        if status == 200:
                            try:
                                payload = response.json()
                            except ValueError:
                                last_error = "invalid JSON"
                                break

                            info = (
                                payload.get("jobPostingInfo") if isinstance(payload, dict) else None
                            )
                            if isinstance(info, dict) and info:
                                return info
                            last_error = "missing jobPostingInfo"
                            break

                        if status == 429:
                            delay = retry_after(
                                response.headers.get("Retry-After"), 8 * (attempt + 1)
                            )
                            if delay > MAX_COOLDOWN:
                                suspended = True
                                break
                            next_start = max(next_start, loop.time() + delay)
                            continue

                        if status != 408 and not 500 <= status < 600:
                            break

                    if attempt < 2:
                        await asyncio.sleep(2**attempt)

            failures[last_error] += 1
            return None

        results = await asyncio.gather(*(fetch(url) for url in urls))

    if failures:
        log.info("Workday async details unavailable: %s", dict(failures))
    return results