# Naming conventions

The rules the code already follows, written down so that a new table, model, column or alert
fits in without a review comment. Where this file and the code disagree, the code wins and this
file is the bug.

## General

- snake_case for databases, tables, columns, dbt models, Python modules and Airflow DAG ids.
- A name says what the thing is first, then what it holds: `stg_country`,
  `fct_indicator_observation`.
- No abbreviations beyond the established ones: `id`, `iso2`, `obs`, `cdc`, `pct`, `usd`, `gdp`.

## Databases and schemas

| Engine | Name | Holds |
|---|---|---|
| PostgreSQL | `wb` | Source tables: written by the ingestion client, read by Debezium |
| PostgreSQL | `ops` | Ingestion bookkeeping: watermarks, run history, rejected rows |
| ClickHouse | `raw` | CDC landing, written only by materialized views |
| ClickHouse | `staging` | dbt views |
| ClickHouse | `marts` | dbt tables |
| ClickHouse | `ops` | Operational views, such as heartbeat lag |

## Tables and views

- PostgreSQL source tables use the singular entity: `country`, `indicator`, `observation`.
- ClickHouse raw objects are named by their role, then the source table:

| Pattern | Role | Example |
|---|---|---|
| `kafka_<table>` | Kafka engine table reading one topic | `raw.kafka_country` |
| `mv_<table>` | Materialized view that writes the landing table | `raw.mv_country` |
| `<table>` | Landing table, `ReplacingMergeTree` | `raw.country` |
| `mv_log_<table>` | Materialized view that writes the event log | `raw.mv_log_country` |
| `cdc_event_log` | Append-only log of every change event | `raw.cdc_event_log` |

- dbt models carry a layer prefix:

| Prefix | Meaning | Example |
|---|---|---|
| `stg_` | Staging view, one per source table: current state, renamed | `stg_observation` |
| `dim_` | Dimension: one row per entity | `dim_country` |
| `fct_` | Fact: one row per measurement, named for what is measured | `fct_indicator_observation` |
| `agg_` | Aggregate at a named grain, then its purpose | `agg_country_year_features` |

- dbt YAML files start with an underscore and name their layer: `_stg__models.yml`,
  `_marts__models.yml`, `_wb__sources.yml`.
- dbt singular tests state what must be true: `assert_<condition>.sql`, for example
  `assert_no_tombstones_reach_staging.sql`.

## Columns

| Pattern | Meaning | Examples |
|---|---|---|
| `<entity>_id` | Key of the entity | `country_id`, `indicator_id` |
| `<entity>_name` | Display name; the source's `name` is renamed in staging | `country_name`, `indicator_name` |
| `is_<state>` | Boolean | `is_unmeasured`, `is_concessional_borrower` |
| `_pct`, `_usd` | The unit is part of the name | `gdp_growth_pct`, `gni_per_capita_usd` |
| `_at` | Timestamp, in UTC | `source_updated_at`, `cdc_synced_at` |
| `obs_` | Attribute of an observation | `obs_year`, `obs_value`, `obs_decimals` |
| `source_` | Carried from the source system | `source_hash`, `source_updated_at` |
| `cdc_` | CDC metadata once it is modelled | `cdc_version`, `cdc_synced_at` |
| leading underscore | System column in the raw layer, never business data | `_op`, `_version`, `_is_deleted`, `_synced_at` |

The raw layer keeps the source's `updated_at` as `src_updated_at`; staging renames it to
`source_updated_at`.

## Pipeline and operations

- Kafka topics are `<prefix>.<schema>.<table>`. The prefix is Debezium's `topic.prefix`, set as
  `CDC_TOPIC_PREFIX` in `.env`.
- The replication slot and the publication are named in `.env` as `PG_REPL_SLOT` and
  `PG_PUBLICATION`, with the project name in front.
- Airflow DAG ids say what the DAG does: `wb_cdc_pipeline`, `cdc_health_monitor`.
- Prometheus alerts are UpperCamelCase and name the condition a person will see, not the cause
  they will have to find: `CdcPipelineStalled`, `ReplicationSlotRetainingWal`,
  `ObservationDataStale`. Every alert carries a `runbook` annotation.
- Python modules are named for their one job: `api_client.py`, `contracts.py`,
  `load_postgres.py`, `exporter.py`.
