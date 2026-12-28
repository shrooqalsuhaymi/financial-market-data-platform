FROM python:3.12-slim@sha256:df5f432ededef71dda688441d1e57f631b2427541ac6cce5cf65da41745d3f76

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

WORKDIR /app

RUN groupadd --gid 10001 monitoring \
    && useradd --uid 10001 \
       --gid 10001 \
       --create-home monitoring

COPY requirements.txt requirements-monitoring.txt ./

RUN python -m pip install --no-cache-dir \
    --only-binary=:all: \
    --upgrade "pip==26.3.1" \
    && python -m pip install --no-cache-dir \
       --only-binary=:all: \
       -r requirements.txt \
       -r requirements-monitoring.txt \
    && python -m pip check

COPY --chown=10001:10001 \
    database.py \
    extract.py \
    url.py \
    pipeline_logging.py \
    ./

COPY --chown=10001:10001 \
    monitoring/__init__.py \
    monitoring/exporter.py \
    monitoring/kafka_metrics.py \
    monitoring/airflow_metrics.py \
    monitoring/database_audit.py \
    ./monitoring/

COPY --chown=10001:10001 \
    monitoring/queries/pipeline_health.sql \
    monitoring/queries/database_audit.sql \
    ./monitoring/queries/

USER 10001:10001

CMD ["python", "-m", "monitoring.exporter"]