# SkyPoints Loyalty Data Pipeline

End-to-end data engineering solution for **SkyPoints**, a global airline loyalty program ingesting billions of daily member profile records (pipe-delimited flat files & country extracts) and semi-structured JSON mileage redemption feeds from partner airlines.

## Architecture Overview

1. **Raw / Landing Layer (`SKYPOINTS_RAW`)**
   - `MEMBER_FLAT_RAW`: Append-only landing table for daily pipe-delimited feeds (`|H|` header and `|D|` detail lines) with source file metadata and feed timestamps for full auditability and replay.
   - `REDEMPTION_JSON_RAW`: Stores raw daily JSON redemption payloads in a Snowflake `VARIANT` column.
2. **Staging & Validation Layer (`SKYPOINTS_STG`)**
   - `MEMBER_PROFILE_STG`: Filters detail (`|D|`) records, trims delimiter padding, standardizes country codes (`AU` $\rightarrow$ `AUS`), parses mixed date formats safely (`TRY_TO_DATE`), and computes derived columns:
     - `AGE`: Completed years computed from `DATE_OF_BIRTH`.
     - `STALE_MEMBER_FLAG`: `TRUE` when `LAST_FLIGHT_DATE` is `NULL` or `DATEDIFF('day', LAST_FLIGHT_DATE, CURRENT_DATE()) > 90`.
   - `MEMBER_PROFILE_QUARANTINE`: Captures records failing mandatory, domain, or date sanity checks without halting batch ingestion.
3. **Curated Country & Fact Layer (`SKYPOINTS_CURATED`)**
   - `TABLE_IND`, `TABLE_USA`, `TABLE_AUS`, `TABLE_CAN`, `TABLE_PHIL`: Country-partitioned target tables clustered by `MEMBER_ID`.
   - **Latest Record Wins & Country Transfers**: Deduplicates staging by `MEMBER_ID` ordered by `RECORD_TS DESC, INGESTED_AT DESC`. When a member relocates to a new country, their stale record is removed from the prior country table and upserted into the new country table via idempotent `MERGE INTO`.
   - `MEMBER_REDEMPTIONS`: Flattened transaction-level table extracted via `LATERAL FLATTEN` (Snowflake) / `explode` (PySpark), joined to `VW_ALL_MEMBERS` on `MEMBER_ID`.

## Scale Design (Billions of Records / Day)

- **Micro-partition pruning & clustering**: Staging and target tables are clustered by `(COUNTRY_CODE, MEMBER_ID)` and `(FEED_DATE, MEMBER_ID)` to keep `MERGE` and cross-country `DELETE` scans localized.
- **Incremental processing**: Raw tables retain `FEED_TIMESTAMP` / `INGESTED_AT` watermarks so daily runs process only newly arrived files idempotently.
- **Fault isolation**: Malformed dates (`2021-13-13`), unpadded dates (`6152022`, `3051985`), and missing mandatory fields are routed to quarantine rather than failing downstream pipelines.

## Repository Structure

```text
skypoints-loyalty-de/
├── README.md
├── requirements.txt
├── .gitignore
├── data/
│   ├── sample_members_flat.txt
│   ├── sample_redemptions.json
│   ├── AUS.csv
│   ├── IND.csv
│   └── USA.csv
├── sql/
│   ├── 01_ddl_tables.sql
│   ├── 02_load_staging.sql
│   ├── 03_merge_countries.sql
│   ├── 04_flatten_redemptions.sql
│   └── 05_dq_checks.sql
├── src/
│   └── skypoints_pipeline/
│       ├── __init__.py
│       ├── transforms.py
│       └── country_router.py
└── tests/
    └── test_transforms.py
