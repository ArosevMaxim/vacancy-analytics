from __future__ import annotations

import csv
import logging
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx

log = logging.getLogger(__name__)

API = "https://api.stackexchange.com/2.3"
SITE = "stackoverflow"
PAGE_SIZE = 100
HEADERS = {"Accept": "application/json"}


def fetch_page(client: httpx.Client, path: str, page: int, **params: Any) -> dict[str, Any]:
    query = {"site": SITE, "pagesize": PAGE_SIZE, "page": page, **params}
    response = client.get(f"{API}{path}", params=query)
    if response.status_code != 200:
        raise RuntimeError(f"Stack Exchange {response.status_code}: {response.text[:300]}")
    data: dict[str, Any] = response.json()
    return data


def fetch_tags(client: httpx.Client, pages: int) -> list[tuple[str, int]]:
    tags: list[tuple[str, int]] = []
    for page in range(1, pages + 1):
        data = fetch_page(client, "/tags", page, order="desc", sort="popular")
        for item in data.get("items", []):
            tags.append((item["name"], int(item["count"])))
        log.info("теги: страница %s, всего %s", page, len(tags))
        if not data.get("has_more"):
            break
        time.sleep(0.5)
    return tags


def fetch_synonyms(client: httpx.Client, pages: int) -> list[tuple[str, str]]:
    synonyms: list[tuple[str, str]] = []
    for page in range(1, pages + 1):
        data = fetch_page(client, "/tags/synonyms", page, order="desc", sort="applied")
        for item in data.get("items", []):
            synonyms.append((item["from_tag"], item["to_tag"]))
        log.info("синонимы: страница %s, всего %s", page, len(synonyms))
        if not data.get("has_more"):
            break
        time.sleep(0.5)
    return synonyms


def save(rows: list[tuple[Any, ...]], header: list[str], path: str) -> None:
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    with Path(path).open("w", encoding="utf-8", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(header)
        writer.writerows(rows)

def fetch_wikis(client: httpx.Client, tags: list[str]) -> dict[str, str]:
    wikis: dict[str, str] = {}
    for i in range(0, len(tags), 20):
        chunk = tags[i : i + 20]
        path = "/tags/" + ";".join(chunk) + "/wikis"
        try:
            data = fetch_page(client, path, 1)
        except RuntimeError as exc:
            log.warning("вики не получены для группы %s: %s", i // 20, exc)
            continue
        for item in data.get("items", []):
            wikis[item["tag_name"]] = item.get("excerpt", "")
        log.info("вики: %s из %s", len(wikis), len(tags))
        time.sleep(0.5)
    return wikis

def fetch_recent_tags(client: httpx.Client, days: int, pages: int = 5) -> list[tuple[str, int]]:
    since = int((datetime.now(UTC) - timedelta(days=days)).timestamp())
    tags: list[tuple[str, int]] = []
    for page in range(1, pages + 1):
        data = fetch_page(
            client, "/tags", page, order="desc", sort="popular", fromdate=since
        )
        for item in data.get("items", []):
            tags.append((item["name"], int(item["count"])))
        log.info("свежие теги: страница %s, всего %s", page, len(tags))
        if not data.get("has_more"):
            break
        time.sleep(0.5)
    return tags

def build_dictionary(tag_pages: int = 20, synonym_pages: int = 20) -> dict[str, int]:
    with httpx.Client(headers=HEADERS, timeout=30.0, follow_redirects=True) as client:
        tags = fetch_tags(client, tag_pages)
        synonyms = fetch_synonyms(client, synonym_pages)
        recent = fetch_recent_tags(client, days=90)
        wikis = fetch_wikis(client, [name for name, _ in tags])

    save(
        [(src, dst) for src, dst in synonyms],
        ["from_tag", "to_tag"],
        "dbt_vacancy/seeds/so_tag_synonyms.csv",
    )
    save(
        [(name, count) for name, count in recent],
        ["tag", "so_questions_90d"],
        "dbt_vacancy/seeds/so_tags_recent.csv",
    )
    save(
        [(name, count, wikis.get(name, "")) for name, count in tags],
        ["tag", "so_questions", "excerpt"],
        "dbt_vacancy/seeds/so_tags.csv",
    )

    return {"tags": len(tags), "synonyms": len(synonyms), "recent": len(recent)}
