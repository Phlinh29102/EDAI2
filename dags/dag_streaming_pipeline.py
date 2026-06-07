"""Airflow DAG for the streaming ingestion pipeline."""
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
        dag_id="streaming_pipeline",
        description="Generated Avro to Kafka media_events and Bronze raw_media_events.",
        start_date=datetime(2026, 1, 1),
        schedule=None,
        catchup=False,
        tags=["media", "streaming", "kafka", "bronze"],
    ) as dag:
        ensure_topic = BashOperator(
            task_id="ensure_media_events_topic",
            bash_command=(
                "python -m data_pipeline.ingestion.topic_admin "
                "--bootstrap-servers localhost:9092 --topic media_events"
            ),
        )

        produce_events = BashOperator(
            task_id="produce_media_events",
            bash_command=(
                "python -m data_pipeline.ingestion.kafka_producer "
                "--stream-path data/streaming --topic media_events"
            ),
        )

        ingest_streaming_bronze = BashOperator(
            task_id="ingest_streaming_bronze",
            bash_command=(
                "python -m data_pipeline.bronze.ingest_streaming "
                "--topic media_events --output-path data/bronze/raw_media_events "
                "--max-messages 1000"
            ),
        )

        ensure_topic >> produce_events >> ingest_streaming_bronze
else:
    dag = None
