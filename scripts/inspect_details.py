import json
import httpx

ASHBY_CANDIDATES = ["tailwind", "addi", "armory", "bynder", "terra", "nous"]

LEVER_URL = "https://api.lever.co/v0/postings/quantummetric?mode=json"
GREENHOUSE_URL = "https://boards-api.greenhouse.io/v1/boards/blueconic/jobs"


def show(label: str, value: object) -> None:
    print(f"\n--- {label} ---")
    print(json.dumps(value, ensure_ascii=False, indent=2)[:1200])


def main() -> None:
    with httpx.Client(timeout=30.0, follow_redirects=True) as client:
        job = client.get(LEVER_URL).json()[0]
        show("LEVER categories", job.get("categories"))
        show("LEVER salaryRange", job.get("salaryRange"))
        print("\nLEVER salaryDescriptionPlain:")
        print((job.get("salaryDescriptionPlain") or "(пусто)")[:300])
        print(f"\nLEVER text (заголовок): {job.get('text')}")
        print(f"LEVER workplaceType: {job.get('workplaceType')}")
        print(f"LEVER createdAt: {job.get('createdAt')}")

        gh = client.get(GREENHOUSE_URL).json()["jobs"][0]
        show("GREENHOUSE location", gh.get("location"))
        show("GREENHOUSE departments", gh.get("departments"))
        show("GREENHOUSE offices", gh.get("offices"))

        print(f"\n{'=' * 60}\nASHBY — ищем борд с вакансиями\n{'=' * 60}")
        for slug in ASHBY_CANDIDATES:
            url = (
                f"https://api.ashbyhq.com/posting-api/job-board/{slug}"
                "?includeCompensation=true"
            )
            jobs = client.get(url).json().get("jobs", [])
            print(f"{slug:<12} вакансий: {len(jobs)}")
            if jobs:
                print("\nПоля вакансии Ashby:")
                for k, v in jobs[0].items():
                    print(f"  {k}: {type(v).__name__}")
                show("ASHBY compensation", jobs[0].get("compensation"))
                break


if __name__ == "__main__":
    main()