import argparse
import logging
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from functools import partial
from typing import Any

from dotenv import load_dotenv

from vacancy_analytics.logging_setup import setup_logging
from vacancy_analytics.sources.platforms.workday import (
    WORKDAY_DIRECTORY,
    WorkdayBoardsFailed,
    WorkdayProgress,
    all_tenants,
    collect_workday,
)

log = logging.getLogger("collect")

ATS_VENDORS = ["lever", "ashby", "greenhouse"]
EIGHTFOLD_TENANTS = ["nvidia", "netflix", "microsoft"]
DIRECTORY = "seeds/lastroundai-ats-company-directory-2026-08.csv"

Task = tuple[str, Callable[[], Any]]


@dataclass
class WorkdayTask:
    tenant: str
    logical_date: date
    with_details: bool
    progress: WorkdayProgress = field(default_factory=WorkdayProgress)

    def __call__(self, *, retry_only: bool = False) -> dict[str, int]:
        return collect_workday(
            self.tenant,
            WORKDAY_DIRECTORY,
            self.logical_date,
            with_details=self.with_details,
            progress=self.progress,
            retry_only=retry_only,
        )


def build_tasks(logical_date: date, sample: bool) -> list[Task]:
    from vacancy_analytics.sources.ats.collect import collect_vendor
    from vacancy_analytics.sources.leaders import amazon, apple, disney, oracle
    from vacancy_analytics.sources.platforms.eightfold import collect_eightfold

    tasks: list[Task] = []

    for vendor in ATS_VENDORS:
        tasks.append((vendor, lambda v=vendor: collect_vendor(v, logical_date, DIRECTORY)))

    tasks.append(("amazon", lambda: amazon.collect_amazon(logical_date)))
    tasks.append(("apple", lambda: apple.collect_apple(logical_date)))
    tasks.append(("oracle", lambda: oracle.collect_oracle(logical_date)))
    tasks.append(
        ("disney", lambda: disney.collect_disney(logical_date, with_details=not sample))
    )

    for tenant in EIGHTFOLD_TENANTS:
        tasks.append(
            (
                tenant,
                lambda t=tenant: collect_eightfold(t, logical_date, with_details=not sample),
            )
        )

    for wd_tenant in all_tenants(WORKDAY_DIRECTORY):
        if wd_tenant == "disney":
            continue

        tasks.append(
            (
                f"wd:{wd_tenant}",
                WorkdayTask(wd_tenant, logical_date, with_details=not sample),
            )
        )

    return tasks


def run_all(
    logical_date: date,
    only: str | None = None,
    sample: bool = False,
    *,
    failed_with_board_statuses: set[str] | None = None,
    retry_delay_seconds: float = 600,
) -> dict[str, str]:
    tasks = build_tasks(logical_date, sample)

    if only:
        tasks = [task for task in tasks if task[0] == only]
        if not tasks:
            raise SystemExit(f"Неизвестный источник: {only}")

    log.info("Дата партиции: %s, источников: %s", logical_date, len(tasks))
    started = datetime.now(UTC)
    results: dict[str, str] = {}

    def attempt(name: str, task: Callable[[], Any]) -> bool:
        log.info("=== %s: старт ===", name)
        task_started = datetime.now(UTC)
        vendor = name.removeprefix("wd:")

        try:
            report = task()
            elapsed = (datetime.now(UTC) - task_started).total_seconds()
            log.info("=== %s: готово за %.0f c — %s ===", name, elapsed, report)
            results[name] = "ok"
            if failed_with_board_statuses is not None:
                failed_with_board_statuses.discard(vendor)
            return True
        except KeyboardInterrupt:
            log.warning("Прервано пользователем")
            raise
        except WorkdayBoardsFailed as exc:
            if failed_with_board_statuses is not None:
                failed_with_board_statuses.add(vendor)
            log.error("=== %s: ОШИБКА — %s ===", name, exc)
            results[name] = f"failed: {exc}"
            return True
        except Exception as exc:
            log.error("=== %s: ОШИБКА — %s ===", name, exc)
            results[name] = f"failed: {exc}"
            return False

    pending: list[tuple[str, WorkdayTask]] = []
    for name, task in tasks:
        if attempt(name, task) and isinstance(task, WorkdayTask) and task.progress.retry_slugs:
            pending.append((name, task))

    if pending:
        board_count = sum(len(task.progress.retry_slugs) for _, task in pending)
        log.warning(
            "Через %.0f секунд повторим %s досок Workday у %s тенантов",
            retry_delay_seconds,
            board_count,
            len(pending),
        )
        time.sleep(retry_delay_seconds)
        for name, task in pending:
            log.info("%s: повтор досок %s", name, ", ".join(sorted(task.progress.retry_slugs)))
            attempt(name, partial(task, retry_only=True))

    total = (datetime.now(UTC) - started).total_seconds()
    log.info("--- Итого %.0f минут ---", total / 60)
    for name, status in results.items():
        log.info("%-14s %s", name, status)
    return results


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