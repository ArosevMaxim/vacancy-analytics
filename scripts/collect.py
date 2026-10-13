import argparse
import logging
from collections.abc import Callable
from datetime import UTC, date, datetime
from typing import Any

from dotenv import load_dotenv

from vacancy_analytics.logging_setup import setup_logging

log = logging.getLogger("collect")

ATS_VENDORS = ["lever", "ashby", "greenhouse"]
EIGHTFOLD_TENANTS = ["nvidia", "netflix", "microsoft"]
DIRECTORY = "seeds/lastroundai-ats-company-directory-2026-08.csv"
WORKDAY_DIRECTORY = "seeds/workday-tenants.csv"

Task = tuple[str, Callable[[], Any]]


def build_tasks(logical_date: date, sample: bool) -> list[Task]:
    from vacancy_analytics.sources.ats.collect import collect_vendor
    from vacancy_analytics.sources.leaders import amazon, apple, oracle
    from vacancy_analytics.sources.platforms.eightfold import collect_eightfold
    from vacancy_analytics.sources.platforms.workday import all_tenants, collect_workday

    tasks: list[Task] = []

    for vendor in ATS_VENDORS:
        tasks.append((vendor, lambda v=vendor: collect_vendor(v, logical_date, DIRECTORY)))

    tasks.append(("amazon", lambda: amazon.collect_amazon(logical_date)))
    tasks.append(("apple", lambda: apple.collect_apple(logical_date)))
    tasks.append(("oracle", lambda: oracle.collect_oracle(logical_date)))

    for tenant in EIGHTFOLD_TENANTS:
        tasks.append(
            (
                tenant,
                lambda t=tenant: collect_eightfold(t, logical_date, with_details=not sample),
            )
        )

    for wd_tenant in all_tenants(WORKDAY_DIRECTORY):
        tasks.append(
            (
                f"wd:{wd_tenant}",
                lambda t=wd_tenant: collect_workday(
                    t, WORKDAY_DIRECTORY, logical_date, with_details=not sample
                ),
            )
        )

    return tasks


def run_all(logical_date: date, only: str | None = None, sample: bool = False) -> None:
    tasks = build_tasks(logical_date, sample)

    if only:
        tasks = [t for t in tasks if t[0] == only]
        if not tasks:
            raise SystemExit(f"Неизвестный источник: {only}")

    log.info("Дата партиции: %s, источников: %s", logical_date, len(tasks))
    started = datetime.now(UTC)
    results: dict[str, str] = {}

    for name, task in tasks:
        log.info("=== %s: старт ===", name)
        task_started = datetime.now(UTC)
        try:
            report = task()
            elapsed = (datetime.now(UTC) - task_started).total_seconds()
            log.info("=== %s: готово за %.0f c — %s ===", name, elapsed, report)
            results[name] = "ok"
        except KeyboardInterrupt:
            log.warning("Прервано пользователем")
            raise
        except Exception as exc:
            log.error("=== %s: ОШИБКА — %s ===", name, exc)
            results[name] = f"failed: {exc}"

    total = (datetime.now(UTC) - started).total_seconds()
    log.info("--- Итого %.0f минут ---", total / 60)
    for name, status in results.items():
        log.info("%-14s %s", name, status)


def main() -> None:
    parser = argparse.ArgumentParser(description="Сбор вакансий из всех источников")
    parser.add_argument("--only", help="собрать только один источник")
    parser.add_argument("--date", help="дата партиции, по умолчанию сегодня")
    parser.add_argument("--sample", action="store_true", help="быстро, без описаний")
    args = parser.parse_args()

    load_dotenv()
    setup_logging()
    logical_date = date.fromisoformat(args.date) if args.date else date.today()
    run_all(logical_date, args.only, args.sample)


if __name__ == "__main__":
    main()