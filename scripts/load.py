import argparse
import logging
from datetime import UTC, date, datetime

from dotenv import load_dotenv

from vacancy_analytics.logging_setup import setup_logging

log = logging.getLogger("load")


def vendors_in_lake(logical_date: date) -> list[str]:
    from vacancy_analytics.storage import JOBS_DATASET, list_keys, make_s3_client

    s3 = make_s3_client()
    prefix = f"{JOBS_DATASET}/"
    dt = f"dt={logical_date.isoformat()}/"
    vendors: set[str] = set()
    for key in list_keys(s3, prefix):
        parts = key.split("/")
        if len(parts) > 2 and parts[2].startswith("dt=") and parts[2] + "/" == dt:
            vendors.add(parts[1].removeprefix("vendor="))
    return sorted(vendors)


def run(
    logical_date: date,
    only: str | None = None,
    *,
    selected_vendors: list[str] | None = None,
) -> dict[str, str]:
    from vacancy_analytics.ods import load_vendor, merge_vendor

    vendors = vendors_in_lake(logical_date) if selected_vendors is None else selected_vendors
    if only:
        vendors = [v for v in vendors if v == only]
        if not vendors:
            raise SystemExit(f"Нет данных за {logical_date} по источнику {only}")

    log.info("Дата: %s, источников в озере: %s", logical_date, len(vendors))
    started = datetime.now(UTC)
    results: dict[str, str] = {}

    for vendor in vendors:
        log.info("=== %s ===", vendor)
        try:
            loaded = load_vendor(vendor, logical_date)
            log.info("%s: загружено %s", vendor, loaded)
            merged = merge_vendor(vendor, logical_date)
            log.info("%s: сравнение %s", vendor, merged)
            results[vendor] = "ok"
        except Exception as exc:
            log.error("%s: ОШИБКА — %s", vendor, exc)
            results[vendor] = f"failed: {exc}"

    total = (datetime.now(UTC) - started).total_seconds()
    log.info("--- Итого %.0f минут ---", total / 60)
    for vendor, status in results.items():
        log.info("%-16s %s", vendor, status)
    return results


def main() -> None:
    parser = argparse.ArgumentParser(description="Загрузка собранного в ODS")
    parser.add_argument("--only", help="один источник")
    parser.add_argument("--date", help="дата партиции, по умолчанию сегодня")
    args = parser.parse_args()

    load_dotenv()
    setup_logging()
    logical_date = date.fromisoformat(args.date) if args.date else date.today()
    run(logical_date, args.only)


if __name__ == "__main__":
    main()