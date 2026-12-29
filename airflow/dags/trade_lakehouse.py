"""Daily run: landing files -> Bronze -> Silver -> Gold.

The tasks call the project's own command line, which lives in a separate virtual
environment, so Airflow's packages and dbt's packages cannot conflict.
"""

import os
from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

LAKEHOUSE = os.environ.get("LAKEHOUSE_BIN", "/opt/lakehouse-venv/bin/lakehouse")
SOURCE = os.environ.get("LAKEHOUSE_SOURCE", "sample")

with DAG(
    dag_id="trade_lakehouse",
    description=__doc__,
    schedule="30 1 * * *",  # UTC. The daily files appear shortly after midnight UTC.
    start_date=datetime(2026, 1, 5),
    # Each run loads every file not loaded before, so a missed day is picked up by the
    # next run and there is nothing to replay.
    catchup=False,
    max_active_runs=1,  # DuckDB allows one writer at a time
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=2),
        "execution_timeout": timedelta(minutes=30),
    },
    tags=["trades"],
) as dag:
    ingest = BashOperator(task_id="ingest", bash_command=f"{LAKEHOUSE} ingest --source {SOURCE}")
    transform = BashOperator(
        task_id="transform_and_test", bash_command=f"{LAKEHOUSE} transform --source {SOURCE}"
    )
    ingest >> transform
