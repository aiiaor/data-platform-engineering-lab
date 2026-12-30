# Order analytics

`restaurant_totals` builds a PostgreSQL table with the sum of order amounts by restaurant and load date. It reads the existing `raw_orders` table produced by the ingestion pipeline.

The Airflow DAG `daily_order_summary_dbt` runs this model by default. The checked-in dbt profile targets the lab's PostgreSQL Service inside Kubernetes and reads its password from `DBT_POSTGRES_PASSWORD`; it is not a laptop-local database profile.

After the custom Airflow image and dbt project are available in the worker, a manual test can be run with:

```bash
kubectl exec -n airflow-lab airflow-worker-0 -c worker -- \
  /home/airflow/dbt-venv/bin/dbt --log-path /tmp/dbt-logs run \
  --project-dir /opt/airflow/dags/repo/data-pipelines/dbt/order_analytics \
  --profiles-dir /opt/airflow/dags/repo/data-pipelines/dbt/order_analytics \
  --target-path /tmp/dbt-target \
  --select restaurant_totals
```

The writable `/tmp` paths keep dbt artifacts out of the git-synced checkout. Running the model requires the PostgreSQL connection, `raw_orders` table, and password to be configured first. The checked-in profile uses a Kubernetes Service hostname: a dbt command run on your laptop needs a local profile and a way to reach PostgreSQL, such as a port-forward. The [self-hosting guide](../../../docs/SELF_HOSTING.md) describes the lab setup.

## Models created by Soft serve

The transformation template creates a model under `models/platform/` and a corresponding pipeline YAML in one PR. Once merged and synced, Airflow generates a separate manual DAG that runs that model using the selected Airflow PostgreSQL connection. Its task creates a temporary dbt profile using the connection details; it does not use the checked-in profile above for that run.

The output schema is `analytics`. The model may be materialized as a rebuilt table, a view, incremental append, or incremental upsert. Incremental queries must choose which rows to process, and upsert requires output columns that identify rows. The generated model and any dbt expressions in the user's query should be reviewed in the PR.
