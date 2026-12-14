# Vacancy Analytics

[![CI](https://github.com/ArosevMaxim/vacancy-analytics/actions/workflows/ci.yml/badge.svg)](https://github.com/ArosevMaxim/vacancy-analytics/actions/workflows/ci.yml)

Vacancy Analytics collects public job postings from company career sites and ATS platforms. It tracks postings across collection runs and uses dbt and Apache Superset to explore technology demand, compensation, and geography.

The **December 13, 2026 snapshot** contains **326,988 postings from 37 sources**. The project includes six dashboards covering both the postings and the health of the sources they came from.

## Dashboards

### Technology Explorer

Select a technology to see which roles mention it, what other tools appear alongside it, and how the collected postings are distributed by publication month. The screenshot shows the dashboard filtered to Python.

![Technology Explorer filtered to Python](docs/D2.PNG)

<details>
<summary><strong>Technology Demand Overview</strong> · Languages, tools, and role breakdowns</summary>

Rank languages and tools by mentions in job postings, and compare posting demand with Stack Overflow activity.

![Technology rankings and a bubble chart comparing demand with community activity](docs/D1.PNG)

</details>

<details>
<summary><strong>Compensation Overview</strong> · Salary floors and pay disclosure</summary>

Compare annualized USD salary floors by role and see how much of the snapshot has comparable pay data. The December 13 snapshot had 8,280 technical postings with comparable USD figures.

![Annual salary floor distribution, role medians, and salary coverage by source](docs/D3.PNG)

</details>

<details>
<summary><strong>Vacancy Geography</strong> · Countries, cities, and remote share</summary>

See where technical postings are concentrated. Country profiles include the share of postings marked remote and the most frequently mentioned technologies.

![Country map, city rankings, and country profiles](docs/D4.PNG)

</details>

<details>
<summary><strong>Vacancy Snapshot Dynamics</strong> · Changes between collection dates</summary>

Compare total postings with counts from boards that succeeded on every included date. The dashboard also tracks how many postings were seen for the first time and how many appeared in earlier snapshots.

![Observed vacancies, source coverage, and first-seen postings across four snapshots](docs/D5.PNG)

</details>

<details>
<summary><strong>Source Health &amp; Data Quality</strong> · Board failures and field coverage</summary>

Find failed or suspicious boards, inspect recorded errors, and see how consistently each source provides descriptions, locations, publication dates, and salaries.

![Board status history, source issue heatmap, and field coverage](docs/D6.PNG)

</details>

## Tech Stack

| Layer | Technologies |
|---|---|
| Collection | Python 3.13, HTTPX |
| Raw archive | MinIO, Parquet, PyArrow |
| Operational storage | PostgreSQL 18 |
| Transformations and data tests | dbt Core, dbt-postgres |
| Analytics and BI | ClickHouse, Apache Superset |
| Scheduling | Apache Airflow |
| Optional event streaming | PostgreSQL outbox, Debezium, Kafka, ClickHouse |
| Development and CI | uv, Docker Compose, Ruff, pytest, GitHub Actions |

## Architecture

```text
Career sites and ATS → Python collectors → MinIO (Parquet)
    → PostgreSQL ODS → dbt marts → ClickHouse → Superset
```

- **Snapshots and retention.** MinIO keeps compressed copies of source data. PostgreSQL holds the current state of each posting and a compact history of when it was observed. The raw retention script checks both the archive and the observation history before dropping old daily partitions.
- **Collection failures.** The pipeline saves board status alongside the data and retries failed Workday boards after the first pass. Vacancy removal is evaluated using successful board collections.
- **BI freshness.** dbt builds and tests the marts in PostgreSQL. Superset reads them through ClickHouse’s PostgreSQL database engine. After each successful build, the pipeline compares posting counts by source for that snapshot in PostgreSQL and ClickHouse.
- **Vacancy lifecycle events.** An optional CDC profile sends `opened`, `removed`, and `reopened` events from a PostgreSQL outbox through Debezium and Kafka. The ClickHouse event view deduplicates messages by event ID.
- **Technology matching benchmark.** On a local sample of 5,000 postings, PostgreSQL and PySpark produced the same matches as dbt. Median runtime was 5.83 s for PostgreSQL and 11.21 s for PySpark. The pipeline uses PostgreSQL for matching.

## Getting Started

### Run locally on Windows

Requires Git, Docker Desktop with Docker Compose, and uv. Run these commands in PowerShell.

```powershell
git clone https://github.com/ArosevMaxim/vacancy-analytics.git
cd vacancy-analytics
Copy-Item .env.example .env
uv sync --locked --python 3.13
```

Set `ODS_PASSWORD`, `CLICKHOUSE_PASSWORD`, `MINIO_ROOT_PASSWORD`, and `S3_SECRET_KEY` in `.env`. Use the same value for `MINIO_ROOT_PASSWORD` and `S3_SECRET_KEY` with the default MinIO username. The commands below use the database and user names from `.env.example`.

Initialize storage on the first run.

```powershell
docker compose up -d --wait minio ods clickhouse
docker compose exec -T minio mc mb --ignore-existing local/raw

foreach ($file in (Get-ChildItem .\sql\ods\00[1-3]*.sql | Sort-Object Name)) {
    Get-Content -Raw -LiteralPath $file.FullName |
        docker compose exec -T ods sh -c 'exec psql -X -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"'
    if ($LASTEXITCODE -ne 0) { throw "Migration failed: $($file.Name)" }
}

'CREATE SCHEMA IF NOT EXISTS analytics_marts' |
    docker compose exec -T ods sh -c 'exec psql -X -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"'
```

Replace `<ODS_PASSWORD>` with the value from your local `.env` to connect ClickHouse to the marts schema.

```powershell
@'
CREATE DATABASE IF NOT EXISTS vacancy_marts
ENGINE = PostgreSQL('ods:5432', 'vacancies', 'ods', '<ODS_PASSWORD>', 'analytics_marts')
'@ | docker compose exec -T clickhouse sh -c 'exec clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD"'
```

Check the setup and run the pipeline. A full collection can take several hours.

```powershell
uv run --no-sync python -X utf8 -m scripts.run_pipeline --check
uv run --no-sync python -X utf8 -u -m scripts.run_pipeline --allow-partial
```

To explore the resulting marts in Superset, start it with `docker compose up -d --build superset`. Open [Superset](http://localhost:8088) and connect to ClickHouse at `clickhouse:8123` using the `vacancy_marts` database.

The optional `airflow` Compose profile includes the `ats_jobs_daily` DAG, which calls the same pipeline on a daily schedule at 04:00 UTC.

## Project Structure

```text
vacancy_analytics/  Source clients, raw archive, ODS loader, and warehouse access
scripts/            Pipeline entry point, diagnostics, and raw retention
dbt_vacancy/        Staging models, intermediate transformations, marts, and tests
dags/               Airflow DAG
sql/                PostgreSQL migrations and ClickHouse event tables
docs/               Superset screenshots
tests/              Python tests
```