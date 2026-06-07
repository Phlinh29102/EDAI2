"""Silver transform for stg_videos."""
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

TARGET_TABLE = "stg_videos"
SOURCE_TABLE = "raw_videos"
REQUIRED_COLUMNS = [
    "video_id",
    "video_title",
    "video_genre",
    "video_duration",
    "upload_date",
]


def build(bronze_path: str | Path):
    """Build stg_videos DataFrame from raw_videos Bronze data."""
    df = read_bronze_parquet(bronze_path)
    require_columns(df, REQUIRED_COLUMNS)
    df = deduplicate_latest(df, ["video_id"], base_order_columns())
    if df["video_duration"].le(0).any():
        raise ValueError("video_duration must be positive")
    df["video_duration"] = df["video_duration"].astype("int32")
    df["upload_date"] = to_date(df["upload_date"])
    return append_silver_audit_columns(df)


def run(bronze_path: str | Path, output_path: str | Path) -> str:
    """Build stg_videos from raw_videos."""
    return write_silver_table(build(bronze_path), output_path, TARGET_TABLE)
