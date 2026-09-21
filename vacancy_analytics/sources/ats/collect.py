import csv
from collections import Counter
from collections.abc import Iterator
from datetime import UTC, date, datetime
from pathlib import Path

import httpx

from vacancy_analytics.sources.ats.client import fetch_boards
from vacancy_analytics.storage import (
    RawJob,
    clear_partition,
    make_s3_client,
    to_raw_job,
    write_board_statuses,
    write_partition,
)


def load_board_slugs(path: str, vendor: str, limit: int | None = None) -> list[str]:
    with Path(path).open(encoding="utf-8", newline="") as f:
        slugs = sorted(
            row["board_slug"]
            for row in csv.DictReader(f)
            if row["ats_vendor"] == vendor
        )
    return slugs if limit is None else slugs[:limit]

class CollectionFailedError(RuntimeError):
    pass


def check_health(report: dict[str, int], max_failed_share: float = 0.2) -> None:
    boards = report["boards"]
    if boards == 0:
        return
    if report["ok"] == 0:
        raise CollectionFailedError(f"Ни один из {boards} бордов не ответил успешно")
    failed_share = report["failed"] / boards
    if failed_share > max_failed_share:
        raise CollectionFailedError(
            f"Не ответили {report['failed']} из {boards} бордов ({failed_share:.0%})"
        )

def collect_vendor(
    vendor: str,
    logical_date: date,
    directory_path: str,
    limit: int | None = None,
) -> dict[str, int]:
    slugs = load_board_slugs(directory_path, vendor, limit)
    boards = [(vendor, slug) for slug in slugs]
    ingested_at = datetime.now(UTC)
    counts: Counter[str] = Counter()
    board_statuses: list[tuple[str, str]] = []

    def raw_jobs(client: httpx.Client) -> Iterator[RawJob]:
        for result in fetch_boards(client, boards):
            counts[result.status] += 1
            counts["jobs"] += len(result.jobs)
            board_statuses.append((result.slug, result.status))
            for job in result.jobs:
                yield to_raw_job(vendor, result.slug, job, ingested_at, logical_date)

    s3 = make_s3_client()
    removed = clear_partition(s3, vendor, logical_date)

    with httpx.Client(timeout=30.0, follow_redirects=True) as client:
        written = write_partition(s3, raw_jobs(client), vendor, logical_date)

    write_board_statuses(s3, board_statuses, vendor, logical_date, ingested_at)
    report = {
        "boards": len(boards),
        "ok": counts["ok"],
        "not_found": counts["not_found"],
        "failed": counts["failed"],
        "jobs": counts["jobs"],
        "files": len(written),
        "bytes": sum(size for _, size in written),
        "removed_files": removed,
    }
    check_health(report)
    return report