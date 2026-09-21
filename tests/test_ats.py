import time

import httpx
import pytest

from vacancy_analytics.sources.ats.client import (
    RateLimiter,
    build_url,
    extract_jobs,
    fetch_board,
    fetch_boards,
)


def test_build_url_greenhouse() -> None:
    url = build_url("greenhouse", "blueconic")
    assert "blueconic" in url
    assert "content=true" in url


def test_build_url_unknown_vendor() -> None:
    with pytest.raises(ValueError):
        build_url("hh_ru", "whatever")


def test_extract_jobs_lever_is_bare_list() -> None:
    payload = [{"id": "1"}, {"id": "2"}]
    assert extract_jobs("lever", payload) == payload


def test_extract_jobs_greenhouse_is_wrapped() -> None:
    payload = {"jobs": [{"id": 1}], "meta": {}}
    assert extract_jobs("greenhouse", payload) == [{"id": 1}]


def test_extract_jobs_handles_garbage() -> None:
    assert extract_jobs("ashby", None) == []
    assert extract_jobs("ashby", {"jobs": "не список"}) == []
    assert extract_jobs("lever", {"неожиданно": "словарь"}) == []


def client_returning(status_code: int, json_body: object = None) -> httpx.Client:

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(status_code, json=json_body)

    return httpx.Client(transport=httpx.MockTransport(handler))


def test_fetch_board_ok() -> None:
    client = client_returning(200, {"jobs": [{"id": 1}, {"id": 2}]})
    result = fetch_board(client, "greenhouse", "any-slug")

    assert result.status == "ok"
    assert len(result.jobs) == 2
    assert result.error is None


def test_fetch_board_not_found() -> None:
    client = client_returning(404)
    result = fetch_board(client, "ashby", "gone")

    assert result.status == "not_found"
    assert result.jobs == []


def test_fetch_board_empty_board_is_ok() -> None:
    client = client_returning(200, {"jobs": []})
    result = fetch_board(client, "greenhouse", "no-openings")

    assert result.status == "ok"
    assert result.jobs == []


def test_fetch_board_retries_then_fails() -> None:
    calls: list[int] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(1)
        raise httpx.ConnectTimeout("таймаут")

    client = httpx.Client(transport=httpx.MockTransport(handler))
    result = fetch_board(client, "lever", "slow", retries=2, backoff=0.0)

    assert result.status == "failed"
    assert result.error is not None
    assert len(calls) == 3


def test_fetch_board_does_not_retry_on_404() -> None:
    calls: list[int] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(1)
        return httpx.Response(404)

    client = httpx.Client(transport=httpx.MockTransport(handler))
    result = fetch_board(client, "greenhouse", "gone", retries=2, backoff=0.0)

    assert result.status == "not_found"
    assert len(calls) == 1


def test_rate_limiter_spaces_calls() -> None:
    limiter = RateLimiter(calls_per_second=20.0)

    start = time.monotonic()
    for _ in range(5):
        limiter.acquire()
    elapsed = time.monotonic() - start

    assert elapsed >= 0.2


def test_fetch_boards_returns_all() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"jobs": [{"id": 1}]})

    client = httpx.Client(transport=httpx.MockTransport(handler))
    boards = [("greenhouse", f"slug-{i}") for i in range(12)]

    results = list(fetch_boards(client, boards, workers=4, calls_per_second=100.0))

    assert len(results) == 12
    assert all(r.status == "ok" for r in results)
