"""Silver transform for stg_interactions."""
from __future__ import annotations

from pathlib import Path

from data_pipeline.silver.base import (
    append_silver_audit_columns,
    base_order_columns,
    deduplicate_latest,
    read_bronze_parquet,
    require_columns,
    require_values,
    write_silver_table,
)

TARGET_TABLE = "stg_interactions"
SOURCE_TABLE = "raw_interactions"
REQUIRED_COLUMNS = [
    "interaction_id",
    "user_id",
    "video_id",
    "interaction_type",
    "likes",
]
INTERACTION_TYPES = {"like", "dislike", "comment", "share"}


def build(bronze_path: str | Path):
    """Build stg_interactions from raw_interactions Bronze data."""
    df = read_bronze_parquet(bronze_path)
    require_columns(df, REQUIRED_COLUMNS)
    df["is_duplicate_source_row"] = df.duplicated(
        subset=["interaction_id"],
        keep=False,
    )
    df = deduplicate_latest(df, ["interaction_id"], base_order_columns())
    require_values(df, "interaction_type", INTERACTION_TYPES)
    df["likes"] = df["likes"].astype("boolean")
    return append_silver_audit_columns(df)


def run(bronze_path: str | Path, output_path: str | Path) -> str:
    """Build stg_interactions from raw_interactions."""
    return write_silver_table(build(bronze_path), output_path, TARGET_TABLE)
