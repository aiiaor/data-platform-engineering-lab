import logging
from contextlib import closing

logger = logging.getLogger(__name__)


def format_records(records, destination_config):
    """Map flat JSON records into destination-column order."""
    columns = destination_config["columns"]
    rows = []
    for index, record in enumerate(records):
        if not isinstance(record, dict):
            raise ValueError(f"Record {index} must be a JSON object")
        row = []
        for column in columns:
            field = column["source_field"]
            if field not in record:
                raise ValueError(f"Record {index} is missing source field {field!r}")
            value = record[field]
            row.append(value)
        rows.append(tuple(row))
    return rows


def write_postgres(rows, destination_config):
    if not rows:
        logger.info("No records to load")
        return

    from airflow.providers.postgres.hooks.postgres import PostgresHook
    from psycopg2 import sql
    from psycopg2.extras import execute_values

    columns = [column["name"] for column in destination_config["columns"]]
    query = sql.SQL("INSERT INTO {} ({}) VALUES %s").format(
        sql.Identifier(destination_config["table"]),
        sql.SQL(", ").join(map(sql.Identifier, columns)),
    )
    if destination_config["write_mode"] == "upsert":
        unique_key = destination_config["unique_key"]
        updates = [
            sql.SQL("{0} = EXCLUDED.{0}").format(sql.Identifier(column))
            for column in columns if column not in unique_key
        ]
        updated_at = destination_config.get("updated_at_column")
        if updated_at:
            updates.append(sql.SQL("{} = now()").format(sql.Identifier(updated_at)))
        action = (sql.SQL("DO UPDATE SET ") + sql.SQL(", ").join(updates)) if updates else sql.SQL("DO NOTHING")
        query += sql.SQL(" ON CONFLICT ({}) {}").format(
            sql.SQL(", ").join(map(sql.Identifier, unique_key)), action,
        )
    hook = PostgresHook(postgres_conn_id=destination_config["connection_id"])
    with closing(hook.get_conn()) as conn:
        with conn:
            with conn.cursor() as cursor:
                execute_values(cursor, query, rows)
