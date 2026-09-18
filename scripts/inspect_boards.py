import json
from typing import Any

import httpx

SAMPLES = {
    "greenhouse": "https://boards-api.greenhouse.io/v1/boards/blueconic/jobs?content=true",
    "lever": "https://api.lever.co/v0/postings/quantummetric?mode=json",
    "ashby": "https://api.ashbyhq.com/posting-api/job-board/qualtrics?includeCompensation=true",
}


def describe(value: Any, indent: int = 2) -> str:
    pad = " " * indent
    if isinstance(value, dict):
        lines = [f"{pad}{k}: {type(v).__name__}" for k, v in value.items()]
        return "\n".join(lines)
    if isinstance(value, list):
        return f"{pad}список из {len(value)}"
    return f"{pad}{type(value).__name__}"


def main() -> None:
    with httpx.Client(timeout=30.0, follow_redirects=True) as client:
        for vendor, url in SAMPLES.items():
            print(f"\n{'=' * 60}\n{vendor.upper()}\n{'=' * 60}")

            data = client.get(url).json()

            print("Ключи верхнего уровня:")
            print(describe(data))

            if isinstance(data, dict):
                jobs = data.get("jobs") or data.get("data") or []
            else:
                jobs = data

            print(f"\nВакансий в ответе: {len(jobs)}")

            if jobs:
                print("\nПоля одной вакансии:")
                print(describe(jobs[0]))

                print("\nПервая вакансия целиком (обрезано):")
                dump = json.dumps(jobs[0], ensure_ascii=False, indent=2)
                print(dump[:2000])


if __name__ == "__main__":
    main()
