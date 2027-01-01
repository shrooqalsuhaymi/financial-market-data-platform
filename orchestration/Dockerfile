FROM apache/airflow:3.4.1-python3.12

USER root

RUN mkdir -p /opt/airflow/project /opt/airflow/venvs /opt/airflow/config \
    && chown -R airflow:0 /opt/airflow/project /opt/airflow/venvs /opt/airflow/config

USER airflow
RUN python -m pip install --no-cache-dir --only-binary=:all: \
    apache-airflow==3.4.1 pyarrow==26.0.1 \
    && python -m pip check

COPY --chown=airflow:0 requirements.txt requirements-dbt.txt /opt/airflow/project/

RUN python -m venv /opt/airflow/venvs/pipeline \
    && /opt/airflow/venvs/pipeline/bin/pip install --no-cache-dir -r /opt/airflow/project/requirements.txt \
    && python -m venv /opt/airflow/venvs/dbt \
    && /opt/airflow/venvs/dbt/bin/pip install --no-cache-dir -r /opt/airflow/project/requirements-dbt.txt

COPY --chown=airflow:0 *.py /opt/airflow/project/
COPY --chown=airflow:0 sql/ /opt/airflow/project/sql/

COPY --chown=airflow:0 analytics/dbt_project.yml analytics/profiles.yml /opt/airflow/project/analytics/
COPY --chown=airflow:0 analytics/models/ /opt/airflow/project/analytics/models/
COPY --chown=airflow:0 analytics/tests/ /opt/airflow/project/analytics/tests/