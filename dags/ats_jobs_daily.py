import os
from datetime import UTC, date, datetime, timedelta

from airflow.sdk import dag, get_current_context, task

VENDORS = ["greenhouse", "lever", "ashby"]
LIMIT_PER_VENDOR = 170


def resolve_run_date() -> date:
    logical_date = get_current_context().get("logical_date")
    return logical_date.date() if logical_date else datetime.now(UTC).date()


@dag(
    dag_id="ats_jobs_daily",
    schedule="0 4 * * *",
    start_date=datetime(2026, 9, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
    tags=["ats", "extract"],
)
def ats_jobs_daily() -> None:
    @task
    def collect(vendor: str) -> dict[str, int]:
        from vacancy_analytics.sources.ats.collect import collect_vendor

        return collect_vendor(
            vendor=vendor,
            logical_date=resolve_run_date(),
            directory_path=os.environ["ATS_DIRECTORY_PATH"],
            limit=LIMIT_PER_VENDOR,
        )

    @task
    def load(vendor: str) -> dict[str, int]:
        from vacancy_analytics.ods import load_vendor

        return load_vendor(vendor, resolve_run_date())

    @task
    def merge(vendor: str) -> dict[str, int]:
        from vacancy_analytics.ods import merge_vendor

        return merge_vendor(vendor, resolve_run_date())

    @task
    def sync() -> None:
        from vacancy_analytics.warehouse import sync_jobs

        sync_jobs(resolve_run_date())

    (
            collect.expand(vendor=VENDORS)
            >> load.expand(vendor=VENDORS)
            >> merge.expand(vendor=VENDORS)
            >> sync()
    )


ats_jobs_daily()