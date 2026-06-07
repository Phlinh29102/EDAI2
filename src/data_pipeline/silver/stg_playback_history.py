"""Silver transform for stg_playback_history."""
from __future__ import annotations

from pathlib import Path

from data_pipeline.silver.base import (
    append_silver_audit_columns,
    base_order_columns,
    deduplicate_latest,
    read_bronze_parquet,
    require_columns,
    to_date,
    write_silver_table,
)

TARGET_TABLE = "stg_playback_history"
SOURCE_TABLE = "raw_playback_history"
REQUIRED_COLUMNS = [
    "session_id",
    "history_id",
    "user_id",
    "video_id",
    "playback_date",
    "watch_hours",
]


def build(bronze_path: str | Path):
    """Build stg_playback_history from raw_playback_history Bronze data."""
    df = read_bronze_parquet(bronze_path)
    require_columns(df, REQUIRED_COLUMNS)
    df["is_duplicate_source_row"] = df.duplicated(subset=["history_id"], keep=False)
    df = deduplicate_latest(df, ["history_id"], base_order_columns())
    if df["watch_hours"].le(0).any():
        raise ValueError("watch_hours must be positive")
    df["playback_date"] = to_date(df["playback_date"])
    df["watch_hours"] = df["watch_hours"].astype("float64")
    return append_silver_audit_columns(df)


def run(bronze_path: str | Path, output_path: str | Path) -> str:
    """Build stg_playback_history from raw_playback_history."""
    return write_silver_table(build(bronze_path), output_path, TARGET_TABLE)
