"""Shared Silver staging interfaces and pandas helpers."""
from __future__ import annotations

from pathlib import Path
from typing import Iterable, Optional, Protocol

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq


class SilverTransform(Protocol):
    """Protocol for Silver table transforms."""

    source_table: str
    target_table: str

    def run(self, bronze_path: str | Path, output_path: str | Path) -> str:
        """Transform Bronze input into a Silver table."""


def require_columns(df: pd.DataFrame, columns: list[str]) -> None:
    """Validate required input columns."""
    missing = [column for column in columns if column not in df.columns]
    if missing:
        raise ValueError(f"Missing required columns: {missing}")


def read_bronze_parquet(path: str | Path) -> pd.DataFrame:
    """Read a Bronze Parquet file or dataset directory into pandas."""
    root = Path(path)
    if not root.exists():
        raise FileNotFoundError(f"Bronze path does not exist: {root}")
    if root.is_file():
        return pq.read_table(root).to_pandas()

    files = sorted(root.rglob("*.parquet"))
    if not files:
        raise FileNotFoundError(f"No Parquet files found under: {root}")
    return pd.concat(
        [pq.read_table(file_path).to_pandas() for file_path in files],
        ignore_index=True,
    )


def silver_output_file(output_path: str | Path, target_table: str) -> Path:
    """Resolve the Parquet output file for a Silver table."""
    resolved = Path(output_path)
    if resolved.suffix == ".parquet":
        return resolved
    return resolved / f"{target_table}.parquet"


def write_silver_table(df: pd.DataFrame, output_path: str | Path, target_table: str) -> str:
    """Write a Silver DataFrame to Parquet."""
    file_path = silver_output_file(output_path, target_table)
    file_path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pandas(df, preserve_index=False), file_path)
    return str(file_path)


def deduplicate_latest(
    df: pd.DataFrame,
    key_columns: Iterable[str],
    order_columns: Optional[Iterable[str]] = None,
) -> pd.DataFrame:
    """Deduplicate by keys, keeping the latest row by available order columns."""
    keys = list(key_columns)
    require_columns(df, keys)
    order = [column for column in (order_columns or []) if column in df.columns]
    sorted_df = df.sort_values(order, kind="mergesort") if order else df.copy()
    return sorted_df.drop_duplicates(subset=keys, keep="last").reset_index(drop=True)


def require_values(df: pd.DataFrame, column: str, allowed_values: set[object]) -> None:
    """Validate allowed non-null values for a column."""
    require_columns(df, [column])
    invalid_values = set(df[column].dropna().unique()) - allowed_values
    if invalid_values:
        raise ValueError(
            f"Invalid values for {column}: {sorted(str(value) for value in invalid_values)}"
        )


def append_silver_audit_columns(df: pd.DataFrame) -> pd.DataFrame:
    """Add common Silver audit fields."""
    result = df.copy()
    result["silver_processed_ts"] = pd.Timestamp.now("UTC").tz_convert(None)
    return result


def base_order_columns() -> list[str]:
    """Default ordering columns for Bronze-to-Silver deduplication."""
    return ["ingest_ts", "source_row_number"]


def to_naive_timestamp(series: pd.Series) -> pd.Series:
    """Convert a pandas Series to timezone-naive timestamps."""
    converted = pd.to_datetime(series)
    if getattr(converted.dt, "tz", None) is not None:
        return converted.dt.tz_convert(None)
    return converted


def to_date(series: pd.Series) -> pd.Series:
    """Convert a pandas Series to Python date values."""
    return pd.to_datetime(series).dt.date
