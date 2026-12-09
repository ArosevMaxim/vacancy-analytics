import os
import subprocess
import sys
from datetime import UTC, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

from airflow.sdk import dag, task

PROJECT_DIR = Path("/opt/airflow/project")
MOSCOW = ZoneInfo("Europe/Moscow")


@dag(
    dag_id="ats_jobs_daily",
    schedule="0 4 * * *",
    start_date=datetime(2026, 9, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    tags=["vacancy-analytics", "dbt"],
)
def ats_jobs_daily() -> None:
    @task(retries=0)
    def refresh_vacancies() -> None:
        snapshot_date = datetime.now(MOSCOW).date().isoformat()
        python = os.environ.get("AIRFLOW_PIPELINE_PYTHON", sys.executable)
        subprocess.run(
            [
                python,
                "-X", "utf8",
                "-u",
                "-m", "scripts.run_pipeline",
                "--date", snapshot_date,
                "--allow-partial",
            ],
            cwd=PROJECT_DIR,
            check=True,
        )

    refresh_vacancies()


ats_jobs_daily()