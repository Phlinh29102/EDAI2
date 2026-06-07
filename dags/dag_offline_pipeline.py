"""Airflow DAG for the offline batch pipeline."""
from __future__ import annotations

from datetime import datetime


try:
    from airflow import DAG
    from airflow.operators.bash import BashOperator
except ImportError:
    DAG = None
    BashOperator = None


if DAG is not None:
    with DAG(
        dag_id="offline_pipeline",
        description="Generated offline Parquet to Bronze, Silver, and Gold batch layers.",
        start_date=datetime(2026, 1, 1),
        schedule="@daily",
        catchup=False,
        tags=["media", "offline", "bronze", "silver", "gold"],
    ) as dag:
        ingest_offline_bronze = BashOperator(
            task_id="ingest_offline_bronze",
            bash_command=(
                "python -m data_pipeline.bronze.ingest_offline "
                "--source-path data/offline --output-path data/bronze"
            ),
        )

        build_silver = BashOperator(
            task_id="build_silver_batch",
            bash_command="echo 'Silver batch transforms are scaffolded for implementation'",
        )

        build_gold = BashOperator(
            task_id="build_gold_batch",
            bash_command="echo 'Gold models are scaffolded for implementation'",
        )

        ingest_offline_bronze >> build_silver >> build_gold
else:
    dag = None
