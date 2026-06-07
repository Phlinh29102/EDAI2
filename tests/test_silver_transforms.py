"""Tests for Silver staging transforms."""
from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq

from data_pipeline.bronze.ingest_streaming import build_bronze_record, write_bronze_batch
from data_pipeline.silver import (
    stg_ad_impressions,
    stg_interactions,
    stg_playback_history,
    stg_stream_events,
    stg_users,
    stg_videos,
)


def test_silver_offline_transforms_dedup_and_validate(tmp_path):
    bronze_root = tmp_path / "bronze"
    silver_root = tmp_path / "silver"

    _write_bronze(
        bronze_root / "raw_users" / "batch.parquet",
        pd.DataFrame(
            {
                "user_id": ["user_1", "user_1", "user_2"],
                "user_age": [30, 31, 40],
                "country": ["US", "US", "GB"],
                "user_subscription": ["free", "basic", "premium"],
                "signup_ts": pd.to_datetime(
                    ["2026-01-01", "2026-01-02", "2026-01-03"]
                ),
                "source_row_number": [0, 1, 2],
            }
        ),
    )
    users_path = stg_users.run(bronze_root / "raw_users", silver_root)
    users = pq.read_table(users_path).to_pandas()
    assert list(users["user_id"]) == ["user_1", "user_2"]
    assert users.loc[users["user_id"] == "user_1", "user_age"].item() == 31

    _write_bronze(
        bronze_root / "raw_videos" / "batch.parquet",
        pd.DataFrame(
            {
                "video_id": ["video_1", "video_1"],
                "video_title": ["old", "new"],
                "video_genre": ["Action", "Action"],
                "video_duration": [120, 180],
                "upload_date": pd.to_datetime(["2026-01-01", "2026-01-02"]),
                "source_row_number": [0, 1],
            }
        ),
    )
    videos = pq.read_table(stg_videos.run(bronze_root / "raw_videos", silver_root)).to_pandas()
    assert len(videos) == 1
    assert videos.loc[0, "video_title"] == "new"

    _write_bronze(
        bronze_root / "raw_playback_history" / "batch.parquet",
        pd.DataFrame(
            {
                "session_id": ["s1", "s1"],
                "history_id": ["h1", "h1"],
                "user_id": ["user_1", "user_1"],
                "video_id": ["video_1", "video_1"],
                "playback_date": pd.to_datetime(["2026-01-01", "2026-01-02"]),
                "watch_hours": [1.0, 2.0],
                "source_row_number": [0, 1],
            }
        ),
    )
    playback = pq.read_table(
        stg_playback_history.run(bronze_root / "raw_playback_history", silver_root)
    ).to_pandas()
    assert len(playback) == 1
    assert playback.loc[0, "watch_hours"] == 2.0
    assert bool(playback.loc[0, "is_duplicate_source_row"])

    _write_bronze(
        bronze_root / "raw_interactions" / "batch.parquet",
        pd.DataFrame(
            {
                "interaction_id": ["i1"],
                "user_id": ["user_1"],
                "video_id": ["video_1"],
                "interaction_type": ["like"],
                "likes": [True],
                "source_row_number": [0],
            }
        ),
    )
    interactions = pq.read_table(
        stg_interactions.run(bronze_root / "raw_interactions", silver_root)
    ).to_pandas()
    assert interactions.loc[0, "interaction_type"] == "like"


def test_stg_ad_impressions_applies_schema_evolution(tmp_path):
    bronze_path = tmp_path / "bronze" / "raw_ad_impressions" / "batch.parquet"
    silver_root = tmp_path / "silver"
    _write_bronze(
        bronze_path,
        pd.DataFrame(
            {
                "impression_id": ["imp_1", "imp_2"],
                "user_id": ["user_1", "user_1"],
                "video_id": ["video_1", "video_1"],
                "advertiser_id": ["adv_1", "adv_1"],
                "cost_nanos": [500000000, 900000000],
                "playback_date": pd.to_datetime(["2026-03-31", "2026-04-02"]),
                "midpoint": [True, True],
                "third_quartile": [True, False],
                "clicked": [False, True],
                "source_row_number": [0, 1],
            }
        ),
    )

    result = pq.read_table(
        stg_ad_impressions.run(
            bronze_path.parent,
            silver_root,
            schema_change_date="2026-04-01",
        )
    ).to_pandas()

    legacy = result[result["impression_id"] == "imp_1"].iloc[0]
    current = result[result["impression_id"] == "imp_2"].iloc[0]
    assert pd.isna(legacy["midpoint"])
    assert pd.isna(legacy["third_quartile"])
    assert legacy["schema_version"] == "legacy"
    assert bool(current["midpoint"])
    assert current["schema_version"] == "current"


def test_stg_stream_events_parses_late_and_deduplicates(tmp_path):
    event_old = _event(
        event_id="event_1",
        event_timestamp=1000,
        created_ts=2000,
        playback_position_seconds=0,
    )
    event_new = _event(
        event_id="event_1",
        event_timestamp=1000,
        created_ts=3000,
        playback_position_seconds=10,
    )

    class Message:
        def __init__(self, payload, offset):
            self.payload = payload
            self._offset = offset

        def value(self):
            return json.dumps(self.payload).encode("utf-8")

        def key(self):
            return self.payload["user_id"].encode("utf-8")

        def topic(self):
            return "media_events"

        def partition(self):
            return 0

        def offset(self):
            return self._offset

    records = [
        build_bronze_record(Message(event_old, 1)),
        build_bronze_record(Message(event_new, 2)),
    ]
    bronze_file = write_bronze_batch(records, tmp_path / "bronze" / "raw_media_events")

    result = pq.read_table(
        stg_stream_events.run(Path(bronze_file).parent.parent, tmp_path / "silver")
    ).to_pandas()

    assert len(result) == 1
    assert result.loc[0, "playback_position_seconds"] == 10
    assert bool(result.loc[0, "is_late_arrival"])
    assert bool(result.loc[0, "is_duplicate_source_event"])
    assert result.loc[0, "arrival_delay_hours"] > 0


def _write_bronze(path: Path, df: pd.DataFrame) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    enriched = df.copy()
    if "ingest_ts" not in enriched.columns:
        enriched["ingest_ts"] = datetime.now(timezone.utc)
    if "source_file" not in enriched.columns:
        enriched["source_file"] = "source.parquet"
    if "source_table" not in enriched.columns:
        enriched["source_table"] = path.parent.name
    if "batch_id" not in enriched.columns:
        enriched["batch_id"] = "batch_test"
    if "source_row_number" not in enriched.columns:
        enriched["source_row_number"] = range(len(enriched))
    enriched.to_parquet(path, index=False)


def _event(**overrides):
    event = {
        "event_id": "event_1",
        "event_type": "playback_start",
        "event_timestamp": 1000,
        "created_ts": 1000,
        "user_id": "user_1",
        "session_id": "session_1",
        "device_type": "web",
        "platform": "web",
        "video_id": "video_1",
        "genre_id": "Action",
        "playback_position_seconds": None,
        "ad_campaign_id": None,
        "midpoint": None,
        "third_quartile": None,
    }
    event.update(overrides)
    return event
