"""Silver transform for stg_ad_impressions."""
from __future__ import annotations

from pathlib import Path
from typing import Any

from data_pipeline.common.schema_evolution import apply_ad_tracking_schema_evolution
from data_pipeline.silver.base import (
    append_silver_audit_columns,
    base_order_columns,
    deduplicate_latest,
    read_bronze_parquet,
    require_columns,
    to_date,
    write_silver_table,
)

TARGET_TABLE = "stg_ad_impressions"
SOURCE_TABLE = "raw_ad_impressions"
DEFAULT_SCHEMA_CHANGE_DATE = "2025-04-01"
REQUIRED_COLUMNS = [
    "impression_id",
    "user_id",
    "video_id",
    "advertiser_id",
    "cost_nanos",
    "playback_date",
    "midpoint",
    "third_quartile",
    "clicked",
]


def build(
    bronze_path: str | Path,
    schema_change_date: Any = DEFAULT_SCHEMA_CHANGE_DATE,
):
    """Build stg_ad_impressions from raw_ad_impressions Bronze data."""
    df = read_bronze_parquet(bronze_path)
    require_columns(df, REQUIRED_COLUMNS)
    df["is_duplicate_source_row"] = df.duplicated(
        subset=["impression_id"],
        keep=False,
    )
    df = deduplicate_latest(df, ["impression_id"], base_order_columns())
    if df["cost_nanos"].le(0).any():
        raise ValueError("cost_nanos must be positive")
    df["playback_date"] = to_date(df["playback_date"])
    df["cost_nanos"] = df["cost_nanos"].astype("int64")
    df["clicked"] = df["clicked"].fillna(False).astype("boolean")
    df = apply_ad_tracking_schema_evolution(df, schema_change_date)
    return append_silver_audit_columns(df)


def run(
    bronze_path: str | Path,
    output_path: str | Path,
    schema_change_date: Any = DEFAULT_SCHEMA_CHANGE_DATE,
) -> str:
    """Build stg_ad_impressions from raw_ad_impressions."""
    return write_silver_table(
        build(bronze_path, schema_change_date=schema_change_date),
        output_path,
        TARGET_TABLE,
    )
