import csv
import random
import time
from collections import Counter
from pathlib import Path

import httpx

CSV_PATH = Path("seeds/lastroundai-ats-company-directory-2026-08.csv")
SAMPLE_PER_VENDOR = 15
PAUSE_SECONDS = 0.3

URL_TEMPLATES = {
    "greenhouse": "https://boards-api.greenhouse.io/v1/boards/{slug}/jobs",
    "lever": "https://api.lever.co/v0/postings/{slug}?mode=json",
    "ashby": "https://api.ashbyhq.com/posting-api/job-board/{slug}",
}


def load_directory(path: Path) -> list[dict[str, str]]:
    with path.open(encoding="utf-8", newline="") as f:
        return list(csv.DictReader(f))


def take_sample(rows: list[dict[str, str]], per_vendor: int) -> list[dict[str, str]]:
    sample: list[dict[str, str]] = []
    for vendor in URL_TEMPLATES:
        of_vendor = [r for r in rows if r["ats_vendor"] == vendor]
        sample.extend(random.sample(of_vendor, min(per_vendor, len(of_vendor))))
    return sample


def check(row: dict[str, str], client: httpx.Client) -> int:
    url = URL_TEMPLATES[row["ats_vendor"]].format(slug=row["board_slug"])
    try:
        return client.get(url).status_code
    except httpx.RequestError:
        return 0


def main() -> None:
    rows = load_directory(CSV_PATH)
    print(f"Загружено строк: {len(rows)}")

    sample = take_sample(rows, SAMPLE_PER_VENDOR)
    print(f"Проверяем бордов: {len(sample)}\n")

    tally: Counter[tuple[str, int]] = Counter()
    with httpx.Client(timeout=15.0, follow_redirects=True) as client:
        for row in sample:
            code = check(row, client)
            tally[(row["ats_vendor"], code)] += 1
            print(f"{row['ats_vendor']:<11} {row['board_slug']:<28} {code}")
            time.sleep(PAUSE_SECONDS)

    print("\nИтого по вендорам и кодам:")
    for (vendor, code), count in sorted(tally.items()):
        print(f"  {vendor:<11} {code}  ->  {count}")

    alive = sum(count for (_, code), count in tally.items() if code == 200)
    print(f"\nЖивых: {alive} из {len(sample)} ({alive / len(sample):.0%})")


if __name__ == "__main__":
    main()
