# Codebase Architecture
## Tech Stack

### Phase 1 — Data Generation

| Category | Tool | Purpose |
|---|---|---|
| Language | Python | All generation code |
| Environment | uv | Package + virtual env management |
| Data processing | Pandas | DataFrame manipulation |
| Parquet I/O | PyArrow | Write partitioned Parquet files |
| Avro I/O | fastavro | Write Avro files (streaming output) |
| Numerics | NumPy | Zipf weights, random sampling |
| Config | PyYAML | Load generator.yaml |
| Testing | pytest | Unit + integration tests |

### Phase 2 — Data Pipeline

| Category | Tool | Version | Purpose |
|---|---|---|---|
| Batch processing | Apache Spark | 3.5 | Bronze → Silver → Gold transforms, feature batch jobs |
| Streaming processing | Apache Flink | 1.18 | `feat_stream_60m` rolling window features |
| Lakehouse storage | Delta Lake | 2.4 | Bronze/Silver/Gold Delta tables |
| Message broker | Apache Kafka | 7.6 (KRaft) | Streaming event transport; no Zookeeper |
| Orchestration | Apache Airflow | 2.9 | DAG scheduling, SLA monitoring, retry |
| Airflow backend | PostgreSQL | 15 | Airflow metadata store |
| Lineage | DataHub | 0.13 | Dataset + job lineage graph |
| Search (DataHub) | Elasticsearch | 7.10 | DataHub metadata search index |
| Containerization | Docker Compose | v2 | Local service orchestration |
| Kafka client | confluent-kafka | 2.x | Python producer for kafka_producer.py |
| Delta Python | delta-spark | 2.4 | PySpark + Delta Lake integration |
| Config | PyYAML | 6.x | Load pipeline.yaml |
| Testing | pytest | 8.x | Pipeline unit + integration tests |

---


## Repo Structure

```
coursework/                  
├── pyproject.toml               # uv — manages both packages
├── uv.lock
├── .python-version
├── docker-compose.yml           # phase 2 services (Kafka, Spark, Flink, Airflow, DataHub)
├── Makefile                     # shortcuts: make generate / make run / make test
├── README.md
├── .gitignore
│
├── config/
│   ├── default.yaml             # main config (generation sizes, schema dates, Kafka, paths)
│   └── test.yaml                # small-scale config for pytest
│
├── data/                        # gitignored
│   ├── offline/                 # phase 1 output → phase 2 input (Parquet)
│   ├── streaming/               # phase 1 output → phase 2 input (Avro, hour=YYYYMMDDHH/)
│   ├── features/                # feature output (Parquet)
│   ├── bronze/                  # phase 2 raw Bronze Parquet
│   ├── silver/                  # phase 2 cleaned Silver output
│   ├── gold/                    # phase 2 Gold output
│   └── schema_registry/         # local JSON schema registry metadata
│
├── src/
│   ├── data_generator/          # phase 1 package — synthetic data generation
│   │   └── ...                  # (see Phase 1 Package Map below)
│   └── data_pipeline/           # phase 2 package — Bronze → Silver → Gold → Features
│       └── ...                  # (see Phase 2 Package Map below)
│
├── dags/                        # Airflow DAGs — mounted directly into Airflow container
│   ├── dag_offline_pipeline.py  # generated Parquet → Bronze → Silver → Gold batch
│   ├── dag_streaming_pipeline.py# Avro → Kafka → Bronze stream
│   ├── dag_feature_pipeline.py  # feat_user_90d → feat_user_unified
│   └── dag_quality_report.py    # scheduled quality checks + DataHub lineage emit
│
└── tests/
    ├── conftest.py              # shared fixtures (test config, small DataFrames)
    ├── test_utils.py
    ├── test_pipeline.py
    ├── test_bronze_ingestion.py
    ├── test_data_pipeline_structure.py
    └── ...
```

---

## Phase 1 Package Map — `src/data_generator/`

```
main.py                          # Repo-level CLI entry point used by make generate
src/data_generator/
├── __init__.py
├── core/
│   ├── config.py                # GeneratorConfig - YAML config loader
│   ├── schema.py                # DataSchema - Parquet & Avro field definitions
│   ├── base_generator.py        # BaseGenerator - abstract root with config+utils
│   └── utils.py                 # RandomDataUtils - Zipf, Bernoulli, duplicates, late timestamps
├── offline/
│   ├── base_table_generator.py  # BaseTableGenerator - schema validation, Parquet I/O
│   ├── users.py                 # UsersGenerator       - dimension table
│   ├── videos.py                # VideoGenerator        - dimension table
│   ├── playback_history.py      # PlaybackHistoryGenerator - fact table (Zipfian video skew)
│   ├── interactions.py          # InteractionGenerator     - fact table (depends on playback)
│   ├── ad_impressions.py        # AdImpressionGenerator    - fact table (schema evolution, CTR)
│   └── offline_data_generator.py# OfflineDataGenerator     - orchestrates all offline generators
├── streaming/
│   ├── stream_data_generator.py # StreamDataGenerator        - chain-based event generation, Avro I/O
│   ├── playback_start.py        # PlaybackStartEventGenerator
│   ├── ad_impression.py         # AdImpressionEventGenerator (streaming ad_impression events)
│   ├── ad_click.py              # AdClickEventGenerator
│   ├── pause.py                 # PauseEventGenerator
│   ├── skip.py                  # SkipEventGenerator
│   └── subscription_cancel.py   # SubscriptionCancelEventGenerator
├── features/
│   ├── feature_engineer.py      # FeatureEngineer - load, compute, merge, save features
│   ├── offline_calculator.py    # OfflineFeatureCalculator    - 90-day stable features
│   └── streaming_calculator.py  # StreamingFeatureCalculator  - rolling window features
└── pipeline/
    ├── orchestrator.py          # PipelineOrchestrator - run offline + streaming + features
    └── quality_report.py        # QualityReport - profile data and generate quality reports
```

---

## Phase 2 Package Map — `src/data_pipeline/`

```
src/data_pipeline/
├── __init__.py
│
├── ingestion/                   # INGESTION LAYER
│   ├── kafka_producer.py        # read Avro files from data/streaming/ → produce to Kafka topic
│   ├── topic_admin.py           # create/list/delete Kafka media_events topic
│   ├── schema_registry.py       # persist generated schemas as local JSON metadata
│   └── __init__.py
│
├── bronze/                      # STORAGE LAYER — raw Bronze Parquet/Delta-compatible layout
│   ├── ingest_offline.py        # Parquet files → Bronze (raw_users, raw_videos,
│   │                            #   raw_playback_history, raw_interactions, raw_ad_impressions)
│   ├── ingest_streaming.py      # Kafka media_events → Bronze raw_media_events
│   │                            #   preserves: ingest_ts, source_file, topic/partition/offset
│   └── __init__.py
│
├── silver/                      # STORAGE LAYER — cleaned Delta Lake
│   ├── stg_users.py             # dedup by user_id; validate subscription enum
│   ├── stg_videos.py            # dedup by video_id; validate genre enum
│   ├── stg_playback_history.py  # dedup by history_id; standardize playback_date
│   ├── stg_interactions.py      # dedup by interaction_id; validate interaction_type enum
│   ├── stg_ad_impressions.py    # dedup by impression_id; NULL midpoint/third_quartile
│   │                            #   for playback_date < schema_change_date
│   ├── stg_stream_events.py     # dedup by event_id (latest created_ts); late arrival flag;
│   │                            #   parse event_timestamp from Avro long → TIMESTAMP
│   └── __init__.py
│
├── gold/                        # STORAGE LAYER — Gold Delta Lake (gold_media schema)
│   ├── dim_users.py             # SCD1 merge from stg_users; generate user_key (SK)
│   ├── dim_videos.py            # SCD1 merge from stg_videos; generate video_key (SK)
│   ├── dim_advertisers.py       # DISTINCT advertiser_id from stg_ad_impressions → dim
│   ├── dim_dates.py             # static generation; includes is_primetime flag
│   ├── fact_playback_watch.py   # incremental merge by history_id + playback_date_key
│   ├── fact_interaction.py      # incremental merge by interaction_id
│   ├── fact_ad_impression.py    # incremental merge by impression_id; schema_version column;
│   │                            #   null-safe indicator columns (is_clicked, is_midpoint_reached)
│   ├── fact_stream_event.py     # incremental append by event_date_key; is_late_arrival flag
│   ├── obt_user_media_activity_daily.py   # grain: (user_id, calendar_date); all fact joins
│   ├── obt_video_performance_daily.py     # grain: (video_id, calendar_date); content metrics
│   └── __init__.py
│
├── features/                    # TRANSFORMATION LAYER — feature store
│   ├── feat_user_90d.py         # Spark batch; 90-day rolling window on fact tables
│   │                            #   → f_user_total_watch_hours_90d, f_user_distinct_genres_90d,
│   │                            #      f_user_historical_ad_ctr_90d, f_user_subscription_churn_risk_90d
│   ├── feat_stream_60m.py       # Flink streaming job; rolling 60-min window on Kafka
│   │                            #   → f_stream_videos_started_30m, f_stream_ad_completion_ratio_60m,
│   │                            #      f_stream_early_skip_rate_60m, f_stream_burst_activity_flag
│   ├── feat_user_unified.py     # Spark ASOF join feat_user_90d + feat_stream_60m
│   │                            #   → final training/scoring table for recommendation model
│   └── __init__.py
│
├── quality/                     # CONSUMPTION LAYER — data quality
│   ├── checks.py                # uniqueness, null, referential, range, distribution checks
│   ├── report.py                # profile tables + generate quality report
│   └── __init__.py
│
├── lineage/                     # ORCHESTRATION LAYER — DataHub
│   ├── datahub_emitter.py       # emit dataset + job lineage after each pipeline run
│   │                            #   covers: Bronze → Silver → Gold → Feature lineage graph
│   └── __init__.py
│
└── common/                      # shared utilities
    ├── spark_session.py         # get/create SparkSession with Delta Lake config
    ├── delta_utils.py           # MERGE, OPTIMIZE, VACUUM helpers
    ├── schema_evolution.py      # NULL logic for midpoint/third_quartile pre-schema_change_date
    ├── config.py                # load default.yaml/test.yaml config
    └── __init__.py
```

---

## Data Flow

### Phase 1 — Data Generation

```
┌────────────────────────────────────────────────────────────────────┐
│ config/default.yaml                                                │
│  random_seed, n_users, n_videos, days_history, burst_windows, ...  │
└────────────────────────┬───────────────────────────────────────────┘
                         │
                         ▼
┌─────────────────────────────────────────────────────────────────────┐
│  PipelineOrchestrator                                               │
│  ┌─────────────────┐   ┌──────────────────┐   ┌──────────────────┐  │
│  │ run_offline()   │   │ run_streaming()  │   │ run_feature_     │  │
│  │                 │   │                  │   │ engineering()    │  │
│  │ Users           │   │ playback_start   │   │                  │  │
│  │ Videos          │   │ ad_impression    │   │ OfflineFeature   │  │
│  │ PlaybackHistory │──▶│ ad_click         │──▶│ Calculator       │  │
│  │ Interactions    │   │ pause/skip       │   │ StreamingFeature │  │
│  │ AdImpressions   │   │ subscription_    │   │ Calculator       │  │
│  │                 │   │   cancel         │   │ merge + save     │  │
│  └────────┬────────┘   └────────┬─────────┘   └─────────┬────────┘  │
└───────────┼─────────────────────┼───────────────────────┼───────────┘
            │                     │                       │
            ▼                     ▼                       ▼
      Parquet files        Avro partitions          Feature Parquet
      (data/offline/)      (data/streaming/)        (data/features/)
```

### Phase 2 — Data Pipeline

```
                        config/default.yaml
                               │
         ┌─────────────────────┼──────────────────────┐
         │                     │                      │
         ▼                     ▼                      ▼
   INGESTION LAYER       INGESTION LAYER        ORCHESTRATION
   (batch)               (streaming)            Airflow DAGs
         │                     │                DataHub lineage
         │               kafka_producer              │
         │               (Avro → Kafka)              │
         │                     │                     │
         ▼                     ▼                     │
   ┌─────────────────────────────────────────┐       │
   │  STORAGE LAYER — Medallion (Delta Lake) │       │
   │                                         │       │
   │  Bronze (raw_*)                         │◀──────┘
   │    raw_users, raw_videos                │
   │    raw_playback_history                 │
   │    raw_interactions                     │
   │    raw_ad_impressions                   │
   │    raw_media_events                     │
   │           │                             │
   │           ▼                             │
   │  Silver (stg_*)                         │
   │    dedup + validate + schema evolution  │
   │           │                             │
   │           ▼                             │
   │  Gold (gold_media)                      │
   │    dim_user, dim_video, dim_advertiser  │
   │    dim_date, dim_device                 │
   │    fact_playback_watch                  │
   │    fact_interaction                     │
   │    fact_ad_impression                   │
   │    fact_stream_event                    │
   │    obt_user_media_activity_daily        │
   │    obt_video_performance_daily          │
   └─────────────────────────────────────────┘
                      │
                      ▼
   ┌─────────────────────────────────────────┐
   │  TRANSFORMATION LAYER — Feature Store   │
   │                                         │
   │  feat_user_90d    (Spark, 60m refresh)  │
   │  feat_stream_60m  (Flink, 5m refresh)   │
   │  feat_user_unified (Spark, 15m refresh) │
   └─────────────────────────────────────────┘
                      │
                      ▼
   ┌─────────────────────────────────────────┐
   │  CONSUMPTION LAYER                      │
   │  BI dashboards / Recommendation model   │
   └─────────────────────────────────────────┘
```

### Phase 2 — Pipeline Dependency Graph (Airflow)

```
Generated offline Parquet ─────────────────────┐
                                               ▼
                                       Bronze batch ingest
                                               ▼
                                       Silver batch transform
                                               ▼
                                  Gold dims → Gold facts → OBT
                                               ▼
                                         feat_user_90d
                                               │
Generated Avro → kafka_producer                │
                      │                        │
                      ▼                        │
              Kafka media_events               │
                      │                        │
                      ▼                        │
              Bronze stream ingest             │
                      ▼                        │
              Silver stream transform          │
                      ▼                        │
              fact_stream_event                │
                      ▼                        │
              feat_stream_60m                  │
                      │                        │
                      └──────────┬─────────────┘
                                 ▼
                         feat_user_unified
                                 ▼
                      BI outputs / ML scoring
```

---

## Phase 1 — Generation Order (Offline)

```
1. Users ───────────────► dimension
2. Videos ──────────────► dimension
3. Playback History ────► fact (no table dependency)
4. Interactions ────────► fact (samples user+video from playback_history)
5. Ad Impressions ──────► fact (samples user+video+date from playback_history)
```

## Phase 1 — Streaming Event Chain

```
1. playback_start ──────────────────── (position=0)
2. ad_impression ───────────────────── (+5-90s, midpoint/third_quartile random)
3. ad_click (optional, ~3%) ────────── (+1-10s after ad)
4. pause (65%) / skip (35%) ───────── (+10-600s, position random)
5. subscription_cancel (optional) ──── (driven by churn_rate_baseline)
```

---

## Component Relationships

### Phase 1 — Inheritance

```
BaseGenerator (core/)
  └── BaseTableGenerator (offline/)
       └── _GeneratorAdapter (inner class of OfflineDataGenerator)
```

### Phase 1 — Ownership

```
PipelineOrchestrator
  ├── owns: OfflineDataGenerator
  │         └── owns: UsersGenerator, VideoGenerator, PlaybackHistoryGenerator,
  │                   InteractionGenerator, AdImpressionGenerator
  │                   (wrapped in _GeneratorAdapter → BaseTableGenerator)
  ├── owns: StreamDataGenerator
  │         └── owns: PlaybackStartEventGenerator, AdImpressionEventGenerator,
  │                   AdClickEventGenerator, PauseEventGenerator, SkipEventGenerator,
  │                   SubscriptionCancelEventGenerator
  └── owns: FeatureEngineer
            ├── owns: OfflineFeatureCalculator
            └── owns: StreamingFeatureCalculator
```

### Phase 1 — Data Dependencies

```
OfflineDataGenerator → writes Parquet → consumed by:
  ├── FeatureEngineer.load_offline()
  ├── PipelineOrchestrator._build_streaming_contexts() [via FeatureEngineer.load_offline()]
  └── QualityReport.profile_offline_tables()

StreamDataGenerator → writes Avro → consumed by:
  ├── FeatureEngineer.load_stream()
  └── QualityReport.profile_stream()

FeatureEngineer → writes Parquet → consumed by:
  └── QualityReport.profile_features()
```

### Phase 2 — Data Dependencies

```
data/offline/ (Parquet) → bronze/ingest_offline.py → Bronze raw_*
data/streaming/ (Avro)  → ingestion/kafka_producer.py → Kafka media_events
                                                              │
                                                              ▼
                                         bronze/ingest_streaming.py → Bronze raw_media_events

Bronze raw_* → silver/stg_*.py → Silver stg_*

Silver stg_* → gold/dim_*.py    → Gold dim_*
             → gold/fact_*.py   → Gold fact_*
             → gold/obt_*.py    → Gold obt_*

Gold fact_*        → features/feat_user_90d.py     → feat_user_90d
Kafka stream       → features/feat_stream_60m.py   → feat_stream_60m
feat_user_90d
+ feat_stream_60m  → features/feat_user_unified.py → feat_user_unified

All pipelines      → lineage/datahub_emitter.py    → DataHub lineage graph
```

---

## Key Design Decisions

### 1. Deterministic Seeds (Phase 1)
Offline table generators create private `np.random.default_rng(seed)` instances from the configured seed. Streaming generation shares a seeded `RandomDataUtils` instance across the stream orchestrator and event generators so event chains advance through one deterministic sequence. This keeps outputs reproducible while avoiding duplicate random streams inside a generator.

### 2. Chain-Based Streaming Events (Phase 1)
Streaming follows a causal chain model (not independent event-type sampling). Each chain corresponds to a mini user session with a fixed sequence: playback_start → ad_impression → (optional ad_click) → pause/skip → (optional subscription_cancel). This produces realistic inter-event timing and correlation.

### 3. Schema Evolution via Date-Based Null Logic (Phase 1 + 2)
The `ad_impressions` table (offline) and streaming events contain `midpoint` / `third_quartile` fields. Records with `playback_date < schema_change_date` (default `2025-04-01`) have these fields as `NULL`; newer records have them populated (~72% reach midpoint, ~68% of those reach third quartile). Silver pipeline propagates NULLs through `common/schema_evolution.py`; Gold derives null-safe indicator columns (`is_midpoint_reached`, `is_third_quartile_reached`) and a `schema_version` flag so dashboards do not break on legacy records.

### 4. Referential Integrity Through Data Sampling (Phase 1)
Fact tables (interactions, ad_impressions) re-sample `(user_id, video_id, playback_date)` tuples from the already-generated `playback_history` DataFrame rather than sampling independently from dimension tables. This guarantees all fact-table foreign keys exist without explicit validation.

### 5. Right-Skewed Distributions (Phase 1)
- **Video popularity**: Zipf distribution with `skew_ratio_popularity` (default 0.80) - ~80% of views go to ~20% of videos.
- **Genre distribution**: Zipf with `skew_ratio_genre` (default 0.75).
- **Streaming ad clicks**: Bernoulli with `ad_click_rate` (default 0.03) - most ad impressions do not produce an `ad_click` event.
- **Subscription tiers**: Zipf-like weights - `free` is most common.

### 6. Output Formats (Phase 1)
- **Offline**: Parquet datasets under `data/offline/{table}/`. Tables with `signup_ts` or `playback_date` are partitioned by those columns; other tables are written as a Parquet file inside their table directory. Schema evolution (midpoint/third_quartile null logic) is based on the `playback_date` column value.
- **Streaming**: Avro object container files, partitioned hourly as `hour=YYYYMMDDHH/events.avro`.
- **Features**: Parquet files at `data/features/refresh_ts=YYYYMMDDHHmm/features.parquet`. The timestamp is the refresh/write timestamp; the table also contains `feature_ts`, which is `window_end` floored to a 15-minute boundary.

### 7. Duplicate Injection Strategy (Phase 1)
- **Offline**: Inline `_inject_duplicates` in each generator - random rows are copied and shuffled into the output (no dedup step).
- **Streaming**: Per-event `bernoulli(duplicate_rate_stream)` - duplicate is appended with `created_ts + 1ms`.
- Both use the same key (`history_id`, `interaction_id`, `event_id`) - dedup removes all but one copy.
- Quality report captures both before-dedup and after-dedup rates.

### 8. Medallion Architecture (Phase 2)
Bronze is append-only with full raw payload preserved plus ingest metadata (`ingest_ts`, `source_file`, Kafka `topic/partition/offset`). Silver applies deduplication by business key, type casting, schema evolution NULL handling, and late-arrival flagging. Gold builds surrogate keys, enforces referential integrity against dimensions, and derives indicator columns. This separation ensures each layer is independently queryable and reprocessable.

### 9. Kafka as Streaming Transport (Phase 2)
Phase 1 generates Avro files partitioned by hour. `ingestion/kafka_producer.py` reads these files and produces records into the `media_events` Kafka topic (KRaft mode, no Zookeeper). This decouples generation from consumption — Flink and Spark Structured Streaming both read from the same topic as independent consumer groups, with `log.retention.hours=168` allowing replay up to 7 days.

### 10. Two-Package Separation (Phase 1 + 2)
`data_generator` and `data_pipeline` are separate Python packages sharing the `data/` directory as their main interface. Phase 1 owns synthetic source generation, while Phase 2 owns ingestion, Bronze/Silver/Gold modeling, quality checks, lineage, and feature pipeline entry points.

---

## Data Quality Dimensions

| Dimension | How It's Injected | How It's Measured |
|---|---|---|
| **Skew** | Zipfian video selection, right-skewed offline/streaming clicks, imbalanced churn | Phase 1: `QualityReport` — popularity skew %, CTR, genre distribution. Phase 2: `quality/checks.py` — distribution checks per run |
| **Cardinality** | Unique user/video/advertiser IDs | Phase 1: `QualityReport` — `nunique()` per table. Phase 2: uniqueness checks on dedup keys |
| **Schema Evolution** | `midpoint`/`third_quartile` NULL before `schema_change_date` (2025-04-01) | Phase 1: null rates before/after date. Phase 2: Silver propagates NULLs; Gold `schema_version` column; quality gate verifies null rates |
| **Duplicates** | Injected random rows (offline) or events (streaming) | Phase 1: before/after dedup rates. Phase 2: Silver dedup by business key; quality report captures dedup counts per run |
| **Late Arrivals** | `created_ts` delayed by 1–48 hours (streaming) | Phase 1: late arrival % and delay hours. Phase 2: `is_late_arrival` flag in `fact_stream_event`; affected windows reprocessed |
| **Bursts** | Events-per-minute multiplied during burst windows | Phase 1: baseline vs. peak events/min. Phase 2: volume checks alert on >50% deviation from 7-day rolling average |
| **Referential Integrity** | Fact tables sample from playback_history (Phase 1); FK checks against dims (Phase 2) | Phase 1: enforced by generation order, verified by tests. Phase 2: referential checks in `quality/checks.py` per run |
