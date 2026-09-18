import csv
import random
import time
from pathlib import Path

import httpx

CSV_PATH = Path("seeds/lastroundai-ats-company-directory-2026-08.csv")
BOARDS_PER_VENDOR = 20
PAUSE = 0.3

URLS = {
    "greenhouse": "https://boards-api.greenhouse.io/v1/boards/{slug}/jobs?content=true",
    "lever": "https://api.lever.co/v0/postings/{slug}?mode=json",
    "ashby": "https://api.ashbyhq.com/posting-api/job-board/{slug}?includeCompensation=true",
}


def extract_jobs(vendor: str, payload: object) -> list[dict]:
    if vendor == "lever":
        return payload if isinstance(payload, list) else []
    return payload.get("jobs", []) if isinstance(payload, dict) else []


def has_salary(vendor: str, job: dict) -> bool:
    if vendor == "lever":
        rng = job.get("salaryRange") or {}
        return bool(rng.get("min"))
    if vendor == "ashby":
        comp = job.get("compensation") or {}
        return bool(comp.get("compensationTiers") or comp.get("summaryComponents"))
    return False


def main() -> None:
    with CSV_PATH.open(encoding="utf-8", newline="") as f:
        rows = list(csv.DictReader(f))

    with httpx.Client(timeout=30.0, follow_redirects=True) as client:
        for vendor, template in URLS.items():
            boards = random.sample(
                [r for r in rows if r["ats_vendor"] == vendor], BOARDS_PER_VENDOR
            )
            total_jobs = 0
            with_salary = 0
            empty_boards = 0

            for row in boards:
                try:
                    payload = client.get(template.format(slug=row["board_slug"])).json()
                except Exception:
                    continue
                jobs = extract_jobs(vendor, payload)
                if not jobs:
                    empty_boards += 1
                total_jobs += len(jobs)
                with_salary += sum(1 for j in jobs if has_salary(vendor, j))
                time.sleep(PAUSE)

            share = f"{with_salary / total_jobs:.0%}" if total_jobs else "—"
            avg = f"{total_jobs / len(boards):.1f}" if boards else "—"
            print(
                f"{vendor:<11} вакансий: {total_jobs:<5} "
                f"с зарплатой: {with_salary:<5} ({share})  "
                f"пустых бордов: {empty_boards}/{len(boards)}  "
                f"в среднем на борд: {avg}"
            )


if __name__ == "__main__":
    main()
