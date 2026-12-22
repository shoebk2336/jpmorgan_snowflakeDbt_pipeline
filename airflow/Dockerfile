
FROM apache/airflow:3.3.0-python3.12

RUN python -m venv /home/airflow/dbt-venv && \
    /home/airflow/dbt-venv/bin/pip install \
    dbt-core==1.11.11 \
    dbt-snowflake==1.11.5