import os
from datetime import datetime, timedelta, timezone

from airflow.sdk import dag, get_current_context, task

VENDORS = ["greenhouse", "lever", "ashby"]
LIMIT_PER_VENDOR = 170


@dag(
    dag_id="ats_jobs_daily",
    schedule="0 4 * * *",
    start_date=datetime(2026, 9, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
    tags=["ats", "extract"],
)
def ats_jobs_daily() -> None:
    @task
    def collect(vendor: str) -> dict[str, int]:
        from vacancy_analytics.pipeline import collect_vendor

        context = get_current_context()
        logical_date = context.get("logical_date")
        run_date = logical_date.date() if logical_date else datetime.now(timezone.utc).date()

        return collect_vendor(
            vendor=vendor,
            logical_date=run_date,
            directory_path=os.environ["ATS_DIRECTORY_PATH"],
            limit=LIMIT_PER_VENDOR,
        )

    collect.expand(vendor=VENDORS)


ats_jobs_daily()