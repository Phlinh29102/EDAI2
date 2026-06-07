"""Silver transform for stg_users."""
from __future__ import annotations

from pathlib import Path

from data_pipeline.silver.base import (
    append_silver_audit_columns,
    base_order_columns,
    deduplicate_latest,
    read_bronze_parquet,
    require_columns,
    require_values,
    to_naive_timestamp,
    write_silver_table,
)

TARGET_TABLE = "stg_users"
SOURCE_TABLE = "raw_users"
REQUIRED_COLUMNS = ["user_id", "user_age", "country", "user_subscription", "signup_ts"]
SUBSCRIPTION_TIERS = {"free", "basic", "premium", "family"}


def build(bronze_path: str | Path):
    """Build stg_users DataFrame from raw_users Bronze data."""
    df = read_bronze_parquet(bronze_path)
    require_columns(df, REQUIRED_COLUMNS)
    df = deduplicate_latest(df, ["user_id"], base_order_columns())
    require_values(df, "user_subscription", SUBSCRIPTION_TIERS)
    df["user_age"] = df["user_age"].astype("int32")
    df["signup_ts"] = to_naive_timestamp(df["signup_ts"])
    return append_silver_audit_columns(df)


def run(bronze_path: str | Path, output_path: str | Path) -> str:
    """Build stg_users from raw_users."""
    return write_silver_table(build(bronze_path), output_path, TARGET_TABLE)
