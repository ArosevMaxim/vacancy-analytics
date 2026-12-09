FROM apache/superset:6.1.0

USER root
COPY requirements-local.txt /app/requirements-local.txt

RUN uv pip install --no-cache -r /app/requirements-local.txt

RUN uv pip list | grep -i clickhouse

USER superset