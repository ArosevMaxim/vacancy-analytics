FROM apache/airflow:3.3.2-python3.13

USER airflow
COPY --chown=airflow:root pyproject.toml /tmp/vacancy-analytics/
COPY --chown=airflow:root vacancy_analytics /tmp/vacancy-analytics/vacancy_analytics/

RUN python -m venv /home/airflow/pipeline-venv \
    && /home/airflow/pipeline-venv/bin/pip install --no-cache-dir \
       /tmp/vacancy-analytics "dbt-core==1.12.6" "dbt-postgres==1.11.0"