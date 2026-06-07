"""Schema evolution helpers for ad tracking fields."""
from __future__ import annotations

from datetime import date, datetime
from typing import Any

import pandas as pd


TRACKING_FIELDS = ("midpoint", "third_quartile")


def parse_schema_change_date(value: Any) -> date:
    """Parse a schema-change date from config/string/date inputs."""
    if isinstance(value, date) and not isinstance(value, datetime):
        return value
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, str):
        return datetime.fromisoformat(value).date()
    raise TypeError(f"Unsupported schema_change_date value: {value!r}")


def apply_ad_tracking_schema_evolution(
    df: pd.DataFrame,
    schema_change_date: Any,
    date_column: str = "playback_date",
) -> pd.DataFrame:
    """Force legacy ad rows to keep VAST tracking fields null before schema change."""
    result = df.copy()
    change_date = parse_schema_change_date(schema_change_date)
    dates = pd.to_datetime(result[date_column]).dt.date
    legacy_mask = dates < change_date

    for field in TRACKING_FIELDS:
        if field not in result.columns:
            result[field] = pd.NA
        result[field] = result[field].astype("boolean")
        result.loc[legacy_mask, field] = pd.NA

    result["schema_version"] = "current"
    result.loc[legacy_mask, "schema_version"] = "legacy"
    return result
