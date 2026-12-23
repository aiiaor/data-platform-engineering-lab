FROM apache/airflow:3.2.2

# Install dbt in a separate Python environment.
RUN python -m venv /home/airflow/dbt-venv \
    && /home/airflow/dbt-venv/bin/pip install --no-cache-dir \
        "dbt-core==1.12.8" \
        "dbt-postgres==1.11.0"

# Allow Airflow tasks to run the dbt command.
ENV PATH="/home/airflow/dbt-venv/bin:${PATH}"
