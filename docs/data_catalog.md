# Data catalogue

Every table and view in the pipeline, layer by layer, with its grain and its columns. The
source of truth is the code: [`sql/oltp/001_schema.sql`](../sql/oltp/001_schema.sql),
[`sql/clickhouse/002_raw_cdc.sql`](../sql/clickhouse/002_raw_cdc.sql) and the dbt models
under [`dbt/models`](../dbt/models). Tests listed here are the dbt tests declared in the
model YAML files.

Layers, in the order data moves through them:

| Layer | Where | Written by | Read by |
|---|---|---|---|
| Source | PostgreSQL, schema `wb` | the Python ingestion client | Debezium |
| Ingestion bookkeeping | PostgreSQL, schema `ops` | the Python ingestion client | the exporter and the Airflow DAGs |
| Raw (CDC landing) | ClickHouse, database `raw` | materialized views over the Kafka engine tables | dbt sources |
| Staging | ClickHouse, database `staging` (views) | dbt | dbt marts |
| Marts | ClickHouse, database `marts` (tables) | dbt | analysts, BI and the feature consumer |

## Source: PostgreSQL `wb`

### `wb.country`

One row per country, keyed by the ISO 3166-1 alpha-3 code.

| Column | Type | Meaning |
|---|---|---|
| `country_id` | text, primary key | ISO3 code |
| `iso2_code` | text | ISO2 code |
| `name` | text | Country name |
| `region_id`, `region_name` | text | World Bank region |
| `admin_region_id` | text | World Bank administrative region |
| `income_level_id`, `income_level` | text | Income classification |
| `lending_type_id`, `lending_type` | text | Lending classification |
| `capital_city` | text | Capital |
| `longitude`, `latitude` | double precision | Capital coordinates |
| `source_hash` | text | Hash of the source record; the upsert writes only when it changes |
| `ingested_at`, `updated_at` | timestamptz | First load and last change |

### `wb.indicator`

One row per World Bank series code.

| Column | Type | Meaning |
|---|---|---|
| `indicator_id` | text, primary key | Series code, for example `IC.BUS.NREG` |
| `name` | text | Series name |
| `source_id`, `source_name` | text | Publishing source |
| `source_note` | text | The World Bank's definition note |
| `unit` | text | Unit of measure, when given |
| `topics` | text | Topic labels |
| `source_hash`, `ingested_at`, `updated_at` | | As for `wb.country` |

### `wb.observation`

One row per country, indicator and year.

| Column | Type | Meaning |
|---|---|---|
| `country_id` | text | Foreign key to `wb.country` |
| `indicator_id` | text | Foreign key to `wb.indicator` |
| `obs_year` | smallint | Observation year |
| `obs_value` | double precision, nullable | The value. Null means not measured that year, which is not zero |
| `obs_decimals` | smallint | Decimal places the World Bank reports |
| `api_last_updated` | date | The series vintage the API reports |
| `source_hash`, `ingested_at`, `updated_at` | | As for `wb.country` |

### `wb.cdc_heartbeat`

A single row that Debezium itself updates through its heartbeat action query on a fixed
interval (see [`cdc/connectors/postgres-source.json`](../cdc/connectors/postgres-source.json)),
so connector lag can be measured even when no business table changes.

| Column | Type | Meaning |
|---|---|---|
| `id` | smallint | Always 1 |
| `beat_at` | timestamptz | Time of the last beat |
| `beat_count` | bigint | Beats so far |

## Ingestion bookkeeping: PostgreSQL `ops`

| Table | Grain | What it records |
|---|---|---|
| `ops.ingest_watermark` | One row per stream | Last successful run, cursor, rows seen and written. Committed in the same transaction as the data |
| `ops.ingest_run` | One row per run | Start, finish, status, pages fetched, rows seen, inserted, updated, unchanged and rejected, and any error |
| `ops.ingest_reject` | One row per rejected record | Rows the pre-load validation gate rejected, with the reason and the payload, kept for review rather than dropped |

## Raw: ClickHouse `raw`

The landing tables hold the PostgreSQL columns as they arrive, with `updated_at` renamed
`src_updated_at`, plus the CDC metadata below. They are `ReplacingMergeTree(_version,
_is_deleted)` tables ordered by the source primary key, so the latest change by log position
wins.

| CDC column | Meaning |
|---|---|
| `_op` | Debezium operation: create, update, delete or snapshot read |
| `_version` | PostgreSQL LSN of the change: the engine's version column |
| `_is_deleted` | 1 for a tombstone |
| `_source_ts` | Commit time at the source |
| `_synced_at` | Arrival time in ClickHouse |

| Object | What it is |
|---|---|
| `raw.kafka_country`, `raw.kafka_indicator`, `raw.kafka_observation`, `raw.kafka_heartbeat` | Kafka engine tables, one per topic, each reading the message as one raw JSON column |
| `raw.mv_country`, `raw.mv_indicator`, `raw.mv_observation`, `raw.mv_heartbeat` | Materialized views that type the JSON and write the landing tables |
| `raw.country`, `raw.indicator`, `raw.observation`, `raw.cdc_heartbeat` | Landing tables, current state after `FINAL` |
| `raw.cdc_event_log` | Append-only log of every change event, keyed on topic, partition and offset so redelivery converges. Kept for a limited retention period so a modelling mistake can be fixed by re-deriving |
| `raw.mv_log_country`, `raw.mv_log_indicator`, `raw.mv_log_observation` | Materialized views that write the event log |

dbt declares source freshness on this layer: the observation table warns sooner than the
dimensions because it is the table that moves on every run.

## Staging: ClickHouse `staging` (dbt views)

Each staging view reads its landing table through the
[`ch_current_state`](../dbt/macros/ch_current_state.sql) macro, so `FINAL` and the tombstone
filter appear in exactly one place, then renames.

### `stg_country`

Grain: one row per `country_id`. Tests: `country_id` not null and unique; `country_name`,
`cdc_version` and `is_concessional_borrower` not null.

| Column | Meaning |
|---|---|
| `country_id`, `iso2_code` | ISO codes |
| `country_name` | From `name` |
| `region_id`, `region_name`, `admin_region_id` | Region |
| `income_level_id`, `income_level` | Income classification |
| `lending_type_id`, `lending_type` | Lending classification |
| `capital_city`, `longitude`, `latitude` | Capital |
| `is_concessional_borrower` | True when the lending type is IDA or a blend of IDA and IBRD |
| `source_hash` | Source record hash |
| `source_updated_at` | Last change at the source |
| `cdc_version` | LSN of the change that produced this row |
| `cdc_synced_at` | Arrival time in ClickHouse |

### `stg_indicator`

Grain: one row per `indicator_id`. Tests: `indicator_id` not null and unique;
`indicator_name` not null.

Columns: `indicator_id`, `indicator_name`, `source_id`, `source_name`, `source_note`, `unit`,
`topics`, `source_hash`, `source_updated_at`, `cdc_version`, `cdc_synced_at`.

### `stg_observation`

Grain: one row per `country_id`, `indicator_id` and `obs_year` (tested as a unique
combination). Rows with a null value are kept on purpose. Tests: keys not null, both foreign
keys related to their staging dimensions, `obs_year` in a plausible range, `is_unmeasured`
not null.

| Column | Meaning |
|---|---|
| `country_id`, `indicator_id`, `obs_year` | The grain |
| `obs_value` | The value, nullable |
| `obs_decimals` | Reported decimal places |
| `series_vintage` | From `api_last_updated` |
| `is_unmeasured` | True when `obs_value` is null |
| `source_hash`, `source_updated_at`, `cdc_version`, `cdc_synced_at` | Lineage and CDC metadata |

## Marts: ClickHouse `marts` (dbt tables)

### `dim_country`

Grain: one row per `country_id`. A `MergeTree` table ordered by `country_id`. Tests:
`country_id` not null and unique; `country_name` not null; `income_level` in the closed set
of World Bank income levels; `latitude` and `longitude` in valid ranges.

Columns: `country_id`, `iso2_code`, `country_name`, `region_id`, `region_name`,
`income_level_id`, `income_level`, `lending_type_id`, `lending_type`,
`is_concessional_borrower`, `capital_city`, `longitude`, `latitude`, `source_updated_at`,
`cdc_synced_at`.

### `dim_indicator`

Grain: one row per `indicator_id`. Tests: `indicator_id` not null and unique;
`indicator_name` not null.

| Column | Meaning |
|---|---|
| `indicator_id`, `indicator_name` | Series code and name |
| `source_name` | Publishing source, `unknown` when missing |
| `topics` | Topic labels, `unclassified` when missing |
| `source_note`, `unit` | Definition note and unit |
| `source_updated_at`, `cdc_synced_at` | Lineage |

### `fct_indicator_observation`

The analytics fact. Grain: one row per country, indicator and year, tested as a unique
combination, which is also the tripwire for an incremental model silently degrading to
appends. Incremental with `delete+insert` on that key, plus a post-hook that removes rows the
source has deleted; a singular test bounds the row count.

| Column | Meaning |
|---|---|
| `country_id`, `indicator_id`, `obs_year` | The grain; both keys related to their dimensions |
| `obs_value`, `is_unmeasured` | The value and whether it was measured |
| `series_vintage`, `obs_decimals` | Vintage and precision |
| `country_name`, `region_name`, `income_level`, `is_concessional_borrower` | Denormalised from `dim_country` through an inner join; `country_name` not null proves the join matched |
| `indicator_name`, `indicator_topic` | Denormalised from `dim_indicator` |
| `cdc_synced_at` | Drives the incremental cutoff |

### `agg_country_year_features`

The machine-learning feature table. Grain: one row per country and year, tested as a unique
combination. Flat and wide: one column per configured indicator (the `ml_features` variable in
[`dbt_project.yml`](../dbt/dbt_project.yml)), nulls kept rather than imputed.

| Column | Meaning |
|---|---|
| `country_id`, `country_name`, `region_name`, `income_level`, `is_concessional_borrower` | Country attributes |
| `obs_year` | Year |
| `new_businesses_registered` | `IC.BUS.NREG` |
| `new_business_density` | `IC.BUS.NDNS.ZS` |
| `account_ownership_pct` | `FX.OWN.TOTL.ZS` |
| `private_credit_pct_gdp` | `FS.AST.PRVT.GD.ZS` |
| `gdp_growth_pct` | `NY.GDP.MKTP.KD.ZG` |
| `gni_per_capita_usd` | `NY.GNP.PCAP.CD` |
| `population_total` | `SP.POP.TOTL`; the one fully dense series, so not null is a real check that the pivot kept its columns |
| `unemployment_pct` | `SL.UEM.TOTL.ZS` |
| `poverty_headcount_pct` | `SI.POV.DDAY` |
| `feature_slots` | How many features are configured |
| `feature_count` | How many are populated on this row |
| `feature_completeness_pct` | `feature_count` as a percentage of `feature_slots` |
| `max_series_vintage` | Latest series vintage among the row's values |

## Operational views: ClickHouse `ops`

`ops.cdc_heartbeat_lag` measures connector lag against the heartbeat row, which is why an
idle business table cannot look like a stopped connector. See
[`design-report.md`](design-report.md#observability-design).
