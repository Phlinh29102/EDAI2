# Media Streaming Platform Gold Zone Schema Design

## 1. Goal

Business-ready Gold model for a Netflix-style media streaming platform, supporting downstream analytics, BI reporting, and recommendation systems.

**Approach:** 
- Fact-Dimension model for structured analytics queries 
- OBT for BI dashboards and ad-hoc exploration
- Feature store for recommendation system training and scoring

**Coursework requirement:** design and implement data pipelines end-to-end, and capture lineage for key datasets (for example, using DataHub or an equivalent metadata/lineage tool).

**Tech stack:** 
- Ingestion & orchestration: Apache Kafka (streaming ingest), Apache Airflow (batch scheduling)
- Processing: Apache Spark (batch), Apache Flink (streaming)
- Storage: Delta Lake on local object storage (Bronze/Silver lakehouse layers)
- Serving: Delta Lake Parquet (Gold/Feature tables)
- Lineage: DataHub

**Schema:** `gold_media` with naming: `dim_`, `fact_`, `obt_`, `feat_` prefix.

**Upstream naming:** Bronze tables use `raw_` prefix; Silver tables use `stg_` prefix.

### Input data profile:
**Source datasets:**

| Dataset | Grain | Key Columns | Volume | Notes |
|---|---|---|---|---|
| users | one per user | user_id, user_age, country, user_subscription, signup_ts | 2,500 total across 120 days (static dim) | free 49.1%, basic 24.5%, premium 15.5%, family 11.0% |
| videos | one per video | video_id, video_title, video_genre, video_duration, upload_date | 1,000 total across 120 days (static dim) | Action top genre 27.5%; bottom 3 genres combined 15.6% |
| playback_history | one per video watch; `session_id` can link multiple watches | history_id, session_id, user_id, video_id, playback_date, watch_hours | ~213 watches/day (25,500 / 120 days) | 2% duplicate rate (CDN); top 20% videos = 65% of views |
| interactions | one per interaction | interaction_id, user_id, video_id, interaction_type, likes | ~128 interactions/day (15,300 / 120 days) | 2% duplicate rate; like 60.9%, comment 18.5%, share 12.2%, dislike 8.4% |
| ad_impressions | one per impression | impression_id, user_id, video_id, advertiser_id, cost_nanos, playback_date, midpoint, third_quartile, clicked | ~84 impressions/day (10,000 / 120 days) | CTR 3.09%; midpoint/third_quartile NULL before 2025-04-01 (60% of records) |
| streaming events | one per event | event_id, event_type, event_timestamp, created_ts, user_id, session_id, video_id, ... | ~1,400 events/min avg (87,417 events / 90 min run) | baseline 963/min, peak 1,033/min; 16.75% late arrivals; 2% duplicates; playback_start 31.5%, ad_impression 31.5% |

**Data velocity:**
- Offline tables (users, videos): static; regenerated periodically as full snapshots
- Offline fact tables (playback_history, interactions, ad_impressions): batch Parquet, partitioned by playback_date
- Streaming events/min, burst up to 1,500 events/min during 20:00-20:30 and 21:00-21:30 windows
  
**Known data issues from Phase 1:**
- Skew: Zipfian video popularity (80% views on 20% content); right-skewed ad CTR (~3% click rate); churn imbalance (~14.5% subscription_cancel rate)
- Schema evolution: midpoint and third_quartile are NULL for playback_date < 2025-04-01; must be handled in Silver/Gold transformations
- Duplicates: 2% duplicate rate in playback_history and interactions (CDN log redundancy); 2% duplicate streaming events (same event_id, different created_ts)
- Late arrivals: 15% of streaming events have created_ts delayed 1-48h beyond event_timestamp (offline mobile sync)

**Assumptions:**
- Business objective: provide reliable, query-efficient Gold datasets for BI dashboards and recommendation system ML training/scoring
- Decision usage: Gold tables for analytics/report; feature tables for recommendation model training and online scoring
- Service level expectation: Gold and feature data must meet agreed freshness and reliability targets
- Explainability and governance: out of scope for current phase 

**SLA targets:**
| Layer | Target freshness | Availability | 
|---|---|---|
| Bronze ingest | <=10m from source arrival | >=99% runs/week |
| Silver transform | <=30m | >=99% runs/week |
| Gold fact/OBT | <=30m incremental | >=99% runs/week |
| feat_user_90d | <=60m | >=99% runs/week |
| feat_stream_60m | <=5m | >=99% runs/week |
| feat_unified | <=15m | >=99% runs/week |

## 2. Dimension tables

| Dimension | Grain | Key Columns | SCD Strategy |
|---|---|---|---|
| `dim_user` | one per user | `user_key` (SK), `user_id` (BK), `user_age`, `country`, `user_subscription`, `signup_ts` | SCD1 — overwrite; subscription tier can change |
| `dim_video` | one per video | `video_key` (SK), `video_id` (BK), `video_title`, `video_genre`, `video_duration`, `upload_date` | SCD1 — overwrite; metadata updates |
| `dim_advertiser` | one per advertiser | `advertiser_key` (SK), `advertiser_id` (BK) | SCD1 — overwrite; no dimension table in source, derived from `ad_impressions` pool |
| `dim_date` | one per date | `date_key` (`yyyymmdd`), `calendar_date`, `day_of_week`, `month`, `year`, `is_weekend`, `is_primetime` | Static — no SCD needed |
| `dim_device` | one per device/platform combo | `device_key` (SK), `device_type`, `platform` | Static — no SCD needed |
| `dim_subscription_tier` | one per tier | `tier_key` (SK), `tier_name` (`free`/`premium`/`family`) | Static — no SCD needed |

## 3. Fact Tables

### 3.1 `fact_playback_watch`

**Grain:** one row per video watch (`history_id`). A viewing session can contain multiple watches linked by `session_id`.

| Column | Type | Description |
|---|---|---|
| `history_id` | string | Degenerate business key for the watch event |
| `session_id` | string | Session identifier shared by one or more video watches |
| `user_key` | bigint | FK to `dim_user` |
| `video_key` | bigint | FK to `dim_video` |
| `playback_date_key` | int | FK to `dim_date` |
| `user_id` | string | Source business key retained for traceability |
| `video_id` | string | Source business key retained for traceability |
| `watch_hours` | double | Watch duration in hours |
| `is_duplicate_source_row` | boolean | Flag from Silver dedup logic |
| `created_at` | timestamp | Gold load timestamp |

**Measures:** `watch_hours`, `watch_count = 1`.

**Dedup strategy:** deduplicate by `history_id`; retain the latest row by ingestion timestamp if duplicate records are observed.

**Primary analytics use:** watch-time reporting, content popularity, user engagement, recommendation training labels.

### 3.2 `fact_interaction`

**Grain:** one row per explicit user interaction (`interaction_id`).

| Column | Type | Description |
|---|---|---|
| `interaction_id` | string | Degenerate business key |
| `user_key` | bigint | FK to `dim_user` |
| `video_key` | bigint | FK to `dim_video` |
| `interaction_date_key` | int | FK to `dim_date`; derived from source or associated playback date |
| `user_id` | string | Source business key retained for traceability |
| `video_id` | string | Source business key retained for traceability |
| `interaction_type` | string | `like`, `dislike`, `comment`, or `share` |
| `likes` | boolean | `true` for like, `false` for dislike, null for comment/share |
| `is_like` | int | 1 if `interaction_type = 'like'`, else 0 |
| `is_dislike` | int | 1 if `interaction_type = 'dislike'`, else 0 |
| `is_comment` | int | 1 if `interaction_type = 'comment'`, else 0 |
| `is_share` | int | 1 if `interaction_type = 'share'`, else 0 |
| `is_duplicate_source_row` | boolean | Flag from Silver dedup logic |
| `created_at` | timestamp | Gold load timestamp |

**Measures:** interaction count, like/dislike/comment/share indicator counts.

**Dedup strategy:** deduplicate by `interaction_id`; retain latest record by ingestion timestamp.

**Referential strategy:** source generation samples `(user_id, video_id)` from playback history. Gold still enforces FK existence against `dim_user` and `dim_video`.

### 3.3 `fact_ad_impression`

**Grain:** one row per ad impression (`impression_id`).

| Column | Type | Description |
|---|---|---|
| `impression_id` | string | Degenerate business key |
| `user_key` | bigint | FK to `dim_user` |
| `video_key` | bigint | FK to `dim_video` |
| `advertiser_key` | bigint | FK to `dim_advertiser` |
| `playback_date_key` | int | FK to `dim_date` |
| `user_id` | string | Source business key retained for traceability |
| `video_id` | string | Source business key retained for traceability |
| `advertiser_id` | string | Source advertiser business key |
| `cost_nanos` | bigint | Impression cost in nanodollars |
| `cost_usd` | decimal(18,6) | `cost_nanos / 1e9` |
| `midpoint` | boolean | Whether ad reached midpoint; null before schema change |
| `third_quartile` | boolean | Whether ad reached third quartile; null before schema change |
| `clicked` | boolean | Whether the impression generated a click |
| `is_clicked` | int | 1 if clicked, else 0 |
| `is_midpoint_reached` | int | 1 if midpoint is true, 0 if false/null |
| `is_third_quartile_reached` | int | 1 if third_quartile is true, 0 if false/null |
| `schema_version` | string | `legacy` before schema change, `current` on/after schema change |
| `created_at` | timestamp | Gold load timestamp |

**Measures:** impression count, click count, CTR, midpoint completion count, third-quartile completion count, ad cost.

**Schema evolution handling:** for `playback_date < schema_change_date`, `midpoint` and `third_quartile` are expected to be null. Gold derives indicator columns with null-safe logic so dashboards do not break when legacy records are included.

**Dedup strategy:** `impression_id` is expected unique in generated data; Silver should still guard with `row_number() over (partition by impression_id order by ingest_ts desc)`.

### 3.4 `fact_stream_event`

**Grain:** one row per streaming event (`event_id`) after deduplication.

| Column | Type | Description |
|---|---|---|
| `event_id` | string | Streaming event business key |
| `event_type` | string | `playback_start`, `pause`, `skip`, `ad_impression`, `ad_click`, `subscription_cancel` |
| `event_timestamp` | timestamp | Client-side event time |
| `created_ts` | timestamp | Ingestion/storage time; may be late |
| `user_key` | bigint | FK to `dim_user` |
| `video_key` | bigint | Nullable FK to `dim_video` |
| `device_key` | bigint | FK to `dim_device` |
| `event_date_key` | int | FK to `dim_date` derived from `event_timestamp` |
| `user_id` | string | Source business key |
| `session_id` | string | Session identifier |
| `video_id` | string | Nullable source video key |
| `genre_id` | string | Nullable genre label from event context |
| `playback_position_seconds` | int | Nullable playback position |
| `ad_campaign_id` | string | Nullable ad campaign identifier |
| `midpoint` | boolean | Nullable ad midpoint tracking field |
| `third_quartile` | boolean | Nullable ad third-quartile tracking field |
| `is_late_arrival` | boolean | `created_ts > event_timestamp` |
| `arrival_delay_hours` | double | Delay between created_ts and event_timestamp |
| `is_duplicate_source_event` | boolean | True for duplicate `event_id` rows observed in Bronze/Silver |
| `created_at` | timestamp | Gold load timestamp |

**Measures:** event count, starts, pauses, skips, ad impressions, ad clicks, subscription cancels, late-arrival count.

**Dedup strategy:** deduplicate by `event_id`; retain the latest row by `created_ts`. This matches the source rule that duplicates share the same `event_id` but may have a slightly different `created_ts`.

**Late-data policy:** streaming aggregations reprocess affected rolling windows when `created_ts` arrives after `event_timestamp`.

---

## 4. OBT Table

### 4.1 `obt_user_media_activity_daily`

**Grain:** one row per `user_id` per `calendar_date`.

**Purpose:** denormalized BI table for daily user engagement, content consumption, and ad performance dashboards. This avoids repeatedly joining multiple facts and dimensions for common dashboard queries.

| Column Group | Columns |
|---|---|
| User attributes | `user_id`, `user_age`, `country`, `user_subscription`, `signup_ts` |
| Date attributes | `calendar_date`, `day_of_week`, `month`, `year`, `is_weekend`, `is_primetime` |
| Playback metrics | `video_watch_count`, `session_count`, `total_watch_hours`, `avg_watch_hours`, `distinct_videos_watched`, `distinct_genres_watched` |
| Interaction metrics | `interaction_count`, `like_count`, `dislike_count`, `comment_count`, `share_count` |
| Ad metrics | `ad_impression_count`, `ad_click_count`, `ad_ctr`, `ad_cost_usd`, `midpoint_reached_count`, `third_quartile_reached_count` |
| Streaming metrics | `stream_event_count`, `playback_start_count`, `pause_count`, `skip_count`, `subscription_cancel_count`, `late_event_count` |
| Audit fields | `gold_updated_at`, `source_batch_id` |

**Source tables:** `fact_playback_watch`, `fact_interaction`, `fact_ad_impression`, `fact_stream_event`, `dim_user`, `dim_video`, `dim_date`.

**Update strategy:** incremental merge by (`user_id`, `calendar_date`). For late streaming events, reprocess impacted dates/windows and update the corresponding OBT rows.

### 4.2 `obt_video_performance_daily`

**Grain:** one row per `video_id` per `calendar_date`.

**Purpose:** content performance reporting and popularity analysis.

**Core columns:** `video_id`, `video_title`, `video_genre`, `video_duration`, `upload_date`, `calendar_date`, `watch_count`, `unique_viewers`, `total_watch_hours`, `avg_watch_hours`, `interaction_count`, `like_count`, `share_count`, `ad_impression_count`, `ad_click_count`, `ad_ctr`, `ad_cost_usd`.

---

## 5. Refresh & Data Quality

**Refresh SLAs:**
- Dimensions: daily full refresh or SCD merge; `dim_date` and static dimensions can be rebuilt as needed
- Offline facts: batch incremental append/merge every 30-60 minutes for coursework scope
- Streaming fact: micro-batch or streaming merge every 5-15 minutes
- OBT tables: incremental merge every 15-30 minutes
- Feature tables: refreshed according to feature SLA targets in Section 6

*Note:* SLA (Service Level Agreement) refers to the agreed operational target for service quality, including freshness, latency, availability, and reliability.

**Quality checks:**
- Uniqueness:
  - `dim_user.user_id`, `dim_video.video_id`, `dim_advertiser.advertiser_id`
  - `fact_playback_watch.history_id`
  - `fact_interaction.interaction_id`
  - `fact_ad_impression.impression_id`
  - `fact_stream_event.event_id` after deduplication
- Referential:
  - all fact `user_key` values exist in `dim_user`
  - all non-null `video_key` values exist in `dim_video`
  - ad facts link to `dim_advertiser`
  - date keys exist in `dim_date`
- Null checks:
  - required business keys and foreign keys are non-null
  - `watch_hours`, `cost_nanos`, event timestamps are non-null where applicable
  - `midpoint` and `third_quartile` are allowed null only for legacy schema rows or non-ad events
- Range checks:
  - `watch_hours > 0`
  - `cost_nanos` within configured cost range
  - `playback_position_seconds >= 0`
  - `created_ts >= event_timestamp` for generated late-arrival semantics
- Duplicate checks:
  - report duplicate rates before and after dedup for `history_id`, `interaction_id`, and `event_id`
- Distribution checks:
  - video popularity remains skewed
  - click rate remains low/right-skewed
  - late-arrival rate remains close to configured value
  - burst windows show elevated events-per-minute
- Schema evolution checks:
  - `midpoint` and `third_quartile` null for records before `schema_change_date`
  - current records have populated ad tracking fields

---

## 6. Feature Store

ML feature tables are maintained in the Gold layer:

Each feature row should include `feature_ts` for point-in-time joins. Streaming-derived features should also preserve the latest contributing `created_ts` or load timestamp for dedup and late-arrival reconciliation.

**Feature tables:**
1. `feat_user_90d`
   - **Grain:** (`user_id`, `feature_ts`)
   - **Source:** `fact_playback_watch`, `fact_ad_impression`, `dim_video`
   - **Features:**
     - `f_user_total_watch_hours_90d`
     - `f_user_distinct_genres_90d`
     - `f_user_historical_ad_ctr_90d`
     - `f_user_subscription_churn_risk_90d`

2. `feat_stream_60m`
   - **Grain:** (`user_id`, `feature_ts`)
   - **Source:** `fact_stream_event`
   - **Features:**
     - `f_stream_videos_started_30m`
     - `f_stream_ad_completion_ratio_60m`
     - `f_stream_early_skip_rate_60m`
     - `f_stream_burst_activity_flag`

3. `feat_user_unified`
   - **Grain:** (`user_id`, `feature_ts`)
   - **Source:** `feat_user_90d` + `feat_stream_60m`
   - **Purpose:** final training/scoring table for recommendation or churn-risk models
   - **Default fill behavior:** zero for counts/rates, `1.0` for churn risk when no activity exists

**Point-in-time correctness:** Do not use feature data later than the label/reference timestamp.

**Dedup note:** keep the latest row when multiple rows share (`user_id`, `feature_ts`), using feature load timestamp or max contributing `created_ts`.

**Refresh:** 15-60 min (`feat_user_90d`), 1-5 min (`feat_stream_60m`), 5-15 min (`feat_user_unified`).

---

## 7. Data Pipeline Design and Implementation Scope

This section defines the implementation scope for the end-to-end data pipelines, including batch ingestion, streaming ingestion, Gold modeling, and feature generation.

Pipeline groups:
1. Bronze ingestion pipelines
   - load generated offline Parquet tables and Kafka `media_events` JSON messages into Bronze
   - keep raw payloads plus ingest metadata (`ingest_ts`, `source_file`, Kafka topic/partition/offset)
   - store Bronze datasets in Delta/Parquet lakehouse storage
2. Silver transformation pipelines
   - clean, deduplicate, type-cast, and standardize records for downstream modeling
   - parse streaming JSON into the unified event schema
   - resolve schema evolution for ad tracking fields
   - store Silver tables in Delta/Parquet lakehouse storage
3. Gold modeling pipelines
   - build/update dimensions, facts, and OBT tables in `gold_media`
4. Feature pipelines
   - build/update `feat_user_90d`, `feat_stream_60m`, and `feat_user_unified`
   - publish freshness and data-quality checks for feature tables

### 7.1 Pipeline SLA Targets

- Bronze ingest freshness: <= 10 minutes from source arrival.
- Silver table freshness: <= 30 minutes.
- Gold fact/OBT freshness: <= 30 minutes.
- Feature freshness:
   - `feat_user_90d`: <= 60 minutes
   - `feat_stream_60m`: <= 5 minutes
   - `feat_user_unified`: <= 15 minutes
- Pipeline availability target: >= 99% successful scheduled runs per week.

Final implementation metrics should report the achieved freshness, availability, and runtime characteristics against these targets.

### 7.2 Pipeline Update Strategy

- Bronze: append-only ingestion with ingest metadata (`ingest_ts`, `source_offset`/`batch_id`).
- Silver: incremental processing with deduplication by business key + event time:
  - `history_id` for playback
  - `interaction_id` for interactions
  - `impression_id` for ad impressions
  - `event_id` for streaming events
- Gold dimensions: SCD1 merge by business key.
- Gold facts: append/merge by fact business key; retain source business keys for lineage.
- OBT tables: incremental merge by natural grain, e.g. (`user_id`, `calendar_date`) and (`video_id`, `calendar_date`).
- Feature tables: incremental recomputation by rolling window + merge by (`user_id`, `feature_ts`) with latest load/contributing `created_ts` retained.
- Backfill policy: for coursework, use no backfill by default; if needed, limit re-runs to at most the last 1 day with idempotent writes.
- Late-arriving data policy: reprocess affected windows and reconcile downstream tables.

### 7.3 Pipeline Controls and Monitoring

- Quality gates per run: schema checks, uniqueness checks, null checks, and referential checks.
- Freshness checks: alert when SLA thresholds are exceeded.
- Volume checks: alert on abnormal drops/spikes versus baseline.
- Run metadata: store run_id, start/end time, status, input/output row counts, and error summary.
- Recovery controls: retry with backoff, dead-letter/quarantine for bad records, and rerun procedure.
- Lineage tracking: publish dataset and job lineage for Bronze -> Silver -> Gold -> Feature tables (for example via DataHub).
- Lineage evidence: include at least one lineage view/screenshot or exported lineage summary for core tables.

### 7.4 Pipeline Dependency Graph

```
Generated offline Parquet ───────┐
                                 ▼
                             Bronze batch
                                 ▼
                             Silver batch ─────────────┐
                                 ▼                     │
                         Gold dimensions/facts          │
                                 ▼                     │
                         OBT + feat_user_90d            │
                                                       ▼
Generated Avro → Kafka media_events → Bronze stream → Silver stream
                                                       ▼
                                             fact_stream_event
                                                       ▼
                                             feat_stream_60m
                                                       ▼
                                      feat_user_unified / BI outputs
```

## 8. Warehouse Optimization

The warehouse design applies the following optimization strategies to reduce scan cost, improve join performance, and support recurring BI and feature workloads.

- Storage/layout:
  - partition `fact_playback_watch`, `fact_interaction`, and `fact_ad_impression` by date key
  - partition `fact_stream_event` by event date/hour for streaming query pruning
  - partition feature tables by `feature_ts` date/hour where applicable
- Clustering/sorting:
  - cluster large facts by `user_id` and `video_id` because most joins and recommendation features are user/content keyed
  - sort `fact_stream_event` by (`event_timestamp`, `event_type`) for rolling-window scans
- Access path optimization:
  - maintain surrogate-key lookup tables for dimensions
  - if using a warehouse with indexes, index business keys (`user_id`, `video_id`, `event_id`, `history_id`, `impression_id`)
- Query optimization:
  - materialize daily OBT tables for dashboard use
  - precompute feature tables rather than recomputing 90-day/60-minute windows for each model job
- Maintenance:
  - compact small streaming files
  - vacuum old files according to retention policy
  - refresh table statistics after major loads

**Optimization evaluation format**
- Workload: query or job being optimized, such as the daily BI dashboard query on `obt_user_media_activity_daily`.
- Bottleneck: root cause of the performance issue, such as full table scans, expensive joins, or skewed partitions.
- Optimization applied: implementation change, such as partitioning by `playback_date_key`, clustering by `user_id`, or compacting small files.
- Result: before/after metrics (runtime, scanned bytes, cost, or resource usage).
- Trade-off: one downside or maintenance cost of the optimization.

**Example (brief):**
- Workload: daily user engagement dashboard filtered by date range and country.
- Bottleneck: repeated joins from playback, interactions, ads, users, videos, and date dimensions caused full scans.
- Optimization: build `obt_user_media_activity_daily`, partition by `calendar_date`, and cluster by `user_id`.
- Result: expected scan reduction because dashboard reads one daily table rather than several raw facts.
- Trade-off: OBT requires extra storage and must be updated when late events arrive.

**Scope boundary with 04:** The next phase reuses these implemented data pipelines and focuses on CI/CD for ML pipelines and inference services.

---

## 9. Design Coverage

This report covers the following design areas:

1. Goal setup: Gold-zone objective, modeling approach, naming conventions, input data profile, assumptions, and SLA targets.
2. Dimension design: grain, keys, and SCD strategy for dimension tables.
3. Fact design: grain, keys, measures, schema evolution handling, and deduplication strategy.
4. OBT design: purpose, grain, and core denormalized columns.
5. Refresh and data quality plan: freshness SLAs and validation checks.
6. Feature store design: feature tables, point-in-time correctness, deduplication policy, and refresh targets.
7. Data pipeline plan: Bronze, Silver, Gold, and feature pipelines, including lakehouse storage, dependencies, SLA targets, update strategy, late-data handling, operational controls, and lineage tracking.
8. Warehouse optimization plan: partitioning, clustering, access path optimization, maintenance operations, and measurement approach.
