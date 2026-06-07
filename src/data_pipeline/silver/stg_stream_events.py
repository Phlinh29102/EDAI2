"""Silver transform for stg_stream_events."""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Dict, List

import pandas as pd

from data_generator.core.schema import DataSchema
from data_pipeline.silver.base import (
    append_silver_audit_columns,
    deduplicate_latest,
    read_bronze_parquet,
    require_columns,
    require_values,
    write_silver_table,
)

TARGET_TABLE = "stg_stream_events"
SOURCE_TABLE = "raw_media_events"
EVENT_TYPES = {
    "playback_start",
    "pause",
    "skip",
    "ad_impression",
    "ad_click",
    "subscription_cancel",
}
REQUIRED_BRONZE_COLUMNS = [
    "raw_payload",
    "ingest_ts",
    "kafka_topic",
    "kafka_partition",
    "kafka_offset",
    "source_offset",
]


def build(bronze_path: str | Path):
    """Build stg_stream_events from raw_media_events Bronze data."""
    bronze = read_bronze_parquet(bronze_path)
    require_columns(bronze, REQUIRED_BRONZE_COLUMNS)
    parsed = _parse_raw_payloads(bronze)
    require_values(parsed, "event_type", EVENT_TYPES)

    parsed["event_timestamp"] = pd.to_datetime(
        parsed["event_timestamp"],
        unit="ms",
        utc=True,
    ).dt.tz_convert(None)
    parsed["created_ts"] = pd.to_datetime(
        parsed["created_ts"],
        unit="ms",
        utc=True,
    ).dt.tz_convert(None)
    parsed["is_late_arrival"] = parsed["created_ts"] > parsed["event_timestamp"]
    parsed["arrival_delay_hours"] = (
        parsed["created_ts"] - parsed["event_timestamp"]
    ).dt.total_seconds() / 3600.0
    parsed["is_duplicate_source_event"] = parsed.duplicated(
        subset=["event_id"],
        keep=False,
    )
    parsed["playback_position_seconds"] = parsed[
        "playback_position_seconds"
    ].astype("Int64")
    for field in ["midpoint", "third_quartile"]:
        parsed[field] = parsed[field].astype("boolean")

    parsed = deduplicate_latest(
        parsed,
        ["event_id"],
        ["created_ts", "ingest_ts", "kafka_offset"],
    )
    return append_silver_audit_columns(parsed)


def run(bronze_path: str | Path, output_path: str | Path) -> str:
    """Build stg_stream_events from raw_media_events."""
    return write_silver_table(build(bronze_path), output_path, TARGET_TABLE)


def _parse_raw_payloads(bronze: pd.DataFrame) -> pd.DataFrame:
    rows: List[Dict[str, Any]] = []
    schema_fields = [field["name"] for field in DataSchema().get_streaming_schema()["fields"]]
    for _, row in bronze.iterrows():
        parse_error = row.get("parse_error")
        if pd.notna(parse_error) and parse_error != "":
            continue
        payload = row["raw_payload"]
        try:
            event = json.loads(payload)
        except (TypeError, json.JSONDecodeError):
            continue
        if not isinstance(event, dict):
            continue
        _validate_streaming_event(event, schema_fields)
        record = {field: event.get(field) for field in schema_fields}
        record.update(
            {
                "ingest_ts": row["ingest_ts"],
                "source_file": row.get("source_file"),
                "kafka_topic": row["kafka_topic"],
                "kafka_partition": row["kafka_partition"],
                "kafka_offset": row["kafka_offset"],
                "source_offset": row["source_offset"],
                "kafka_key": row.get("kafka_key"),
            }
        )
        rows.append(record)

    if not rows:
        raise ValueError("No valid raw streaming payloads found")
    return pd.DataFrame(rows)


def _validate_streaming_event(event: Dict[str, Any], schema_fields: List[str]) -> None:
    event_fields = set(event)
    expected_fields = set(schema_fields)
    missing = expected_fields - event_fields
    extra = event_fields - expected_fields
    if missing:
        raise ValueError(f"Missing streaming fields: {sorted(missing)}")
    if extra:
        raise ValueError(f"Unexpected streaming fields: {sorted(extra)}")
