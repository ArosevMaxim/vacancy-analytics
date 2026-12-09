import argparse
import logging
import os
import subprocess
import sys
from contextlib import closing
from datetime import date
from pathlib import Path

from dotenv import load_dotenv

from scripts import collect, load
from vacancy_analytics.logging_setup import setup_logging
from vacancy_analytics.ods import connect_ods, load_vendor
from vacancy_analytics.storage import RAW_BUCKET, make_s3_client
from vacancy_analytics.warehouse import verify_bi_snapshot

log = logging.getLogger("pipeline")


def check_services(logical_date: date) -> None:
    make_s3_client().head_bucket(Bucket=RAW_BUCKET)
    with closing(connect_ods()) as conn, conn.cursor() as cur:
        cur.execute("select max(last_seen_date) from ods.jobs")
        row = cur.fetchone()
        if row and row[0] is not None and logical_date < row[0]:
            raise RuntimeError(f"В ODS уже есть наблюдения за {row[0]}.")


def main() -> int:
    parser = argparse.ArgumentParser(description="Сбор вакансий и обновление витрин")
    parser.add_argument("--date", type=date.fromisoformat, default=date.today())
    parser.add_argument("--only", help="имя задачи сбора, например wd:adobe")
    parser.add_argument("--allow-partial", action="store_true")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--check", action="store_true")
    mode.add_argument("--dbt-only", action="store_true")
    mode.add_argument("--verify-only", action="store_true")
    args = parser.parse_args()

    load_dotenv()
    setup_logging()
    if args.verify_only:
        verify_bi_snapshot(args.date)
        return 0
    dbt = Path(sys.executable).with_name("dbt.exe" if os.name == "nt" else "dbt")
    if not dbt.is_file():
        parser.exit(1, "dbt не найден в окружении Python.\n")

    if not args.dbt_only:
        check_services(args.date)
        if args.check:
            log.info("MinIO, ODS и dbt готовы к запуску за %s", args.date)
            return 0

        failed_with_board_statuses: set[str] = set()
        collected = collect.run_all(
            args.date,
            only=args.only,
            failed_with_board_statuses=failed_with_board_statuses,
        )
        status_load_failed = False
        for vendor in sorted(failed_with_board_statuses):
            try:
                loaded_statuses = load_vendor(vendor, args.date, boards_only=True)
                log.info("%s: загружено статусов досок: %s", vendor, loaded_statuses["boards"])
            except Exception:
                log.exception("%s: не удалось загрузить статусы досок", vendor)
                status_load_failed = True

        vendors = sorted(
            name.removeprefix("wd:")
            for name, result in collected.items()
            if result == "ok"
        )
        failed = sorted(name for name, result in collected.items() if result != "ok")
        if not vendors:
            log.error("Сбор не завершился успешно ни для одного источника")
            return 1

        loaded = load.run(args.date, selected_vendors=vendors)
        if status_load_failed or any(result != "ok" for result in loaded.values()):
            log.error("Загрузка в ODS завершилась с ошибками")
            return 1
        if failed:
            log.warning("Источники без новой выгрузки: %s", ", ".join(failed))
            if not args.allow_partial:
                return 1

    cmd = [
        str(dbt), "build",
        "--project-dir", "dbt_vacancy",
        "--profiles-dir", "dbt_vacancy",
    ]
    status = subprocess.run(cmd, check=False).returncode
    if status == 0:
        verify_bi_snapshot(args.date)
    return status


if __name__ == "__main__":
    raise SystemExit(main())