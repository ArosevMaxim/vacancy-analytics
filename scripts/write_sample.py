import csv
import random
from datetime import date, datetime, timezone
from pathlib import Path

import httpx
from dotenv import load_dotenv

from vacancy_analytics.ats import fetch_board
from vacancy_analytics.storage import (
    build_object_key,
    make_s3_client,
    to_raw_job,
    write_parquet,
)

CSV_PATH = Path("seeds/lastroundai-ats-company-directory-2026-08.csv")
BOARDS_PER_VENDOR = 10


def main() -> None:
    load_dotenv()

    with CSV_PATH.open(encoding="utf-8", newline="") as f:
        rows = list(csv.DictReader(f))

    logical_date = date.today()
    ingested_at = datetime.now(timezone.utc)
    s3 = make_s3_client()

    with httpx.Client(timeout=30.0, follow_redirects=True) as client:
        for vendor in ("greenhouse", "lever", "ashby"):
            boards = random.sample(
                [r for r in rows if r["ats_vendor"] == vendor], BOARDS_PER_VENDOR
            )

            raw_jobs = []
            raw_bytes = 0
            for row in boards:
                result = fetch_board(client, vendor, row["board_slug"])
                if result.status != "ok":
                    continue
                for job in result.jobs:
                    raw_job = to_raw_job(
                        vendor, row["board_slug"], job, ingested_at, logical_date
                    )
                    raw_jobs.append(raw_job)
                    raw_bytes += len(raw_job.raw.encode("utf-8"))

            key = build_object_key(vendor, logical_date)
            size = write_parquet(s3, raw_jobs, key)

            ratio = f"{raw_bytes / size:.1f}x" if size else "—"
            print(
                f"{vendor:<11} вакансий: {len(raw_jobs):<5} "
                f"JSON: {raw_bytes / 1024:>8.0f} KB  "
                f"Parquet: {size / 1024:>7.0f} KB  сжатие: {ratio}"
            )
            print(f"            {key}")


if __name__ == "__main__":
    main()