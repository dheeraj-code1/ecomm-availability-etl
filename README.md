# E-Commerce Availability Analytics ETL Pipeline

A PySpark-based ETL pipeline that ingests e-commerce product availability data from **Google Cloud Storage** and **MySQL**, computes multi-dimensional analytics summaries, and writes results back to a MySQL analytics database.

---

## What It Does

For each configured customer/brand, the pipeline:

1. **Reads 180 days of Parquet data** from GCS (product availability records by SKU, platform, and pincode)
2. **Reads today's live data** from a MySQL staging table via JDBC
3. **Enriches both datasets** by joining against mapping tables (OEM codes, city mappings, product titles)
4. **Computes 8 entity-type metrics** across 4 date windows (today, 7d, 30d, 90d):

| Entity Type | Description |
|---|---|
| `Overall-Summary` | Overall availability %, OOS product count, dark store gaps |
| `Own-SKU-Availability` | Platform-wise availability breakdown for owned SKUs |
| `Availabilityby-SKU-Overtime` | Per-SKU availability trend over 90 days |
| `OOS-Products-Today` | SKUs with availability ≤ 40% today |
| `Darkstore-Listing-Gaps` | Dark stores where products are dispatched but not listed |
| `Competition-Availability` | Competitor brand availability vs. own brand gap per platform |
| `Availability-Score` | Daily aggregate availability score over the date window |
| `Competition-OOS` / `Stock-out-Forecast` | On-hold (requires additional data integration) |

5. **Writes the results** as JSON rows into a MySQL summary table

---

## Tech Stack

| Layer | Technology |
|---|---|
| Processing engine | Apache Spark 3.4.1 (PySpark) |
| Cloud storage | Google Cloud Storage (Parquet) |
| Operational DB | MySQL 8 (JDBC via `mysql-connector-j`) |
| Analytics DB | MySQL (SQLAlchemy) |
| Containerisation | Docker (Ubuntu 22.04 + OpenJDK 17) |
| Secrets | `python-dotenv` (`.env` file, never committed) |

---

## Project Structure

```
.
├── main.py              # Pipeline entry point — metric computation + orchestration
├── helper.py            # DataHandler class, GCS reader, JDBC reader, date utils
├── pricing.py           # Pricing analytics module (separate pipeline)
├── Dockerfile           # Container definition (Spark + Python + connectors)
├── requirements.txt     # Python dependencies
├── re.txt               # Additional runtime dependencies
├── .env                 # Credentials and config — NOT committed (see .gitignore)
└── .env.example         # Template showing required env variables
```

---

## Setup

### 1. Prerequisites

- Docker
- A GCP service account JSON key with read access to the GCS bucket
- MySQL access to production and analytics databases

### 2. Configure environment variables

Copy `.env.example` to `.env` and fill in your values:

```bash
cp .env.example .env
```

Key variables to set:

```env
# MySQL — production data source
PROD_DB_HOST=...
PROD_DB_USERNAME=...
PROD_DB_PASSWORD=...
PROD_DB_PORT=...
PROD_DB_NAME=...

# MySQL — analytics output target
SUMMARY_DB_HOST=...
SUMMARY_DB_USERNAME=...
SUMMARY_DB_PASSWORD=...
SUMMARY_DB_PORT=...
SUMMARY_DB_NAME=...

# GCS
GCS_BUCKET_NAME=...
GCS_DATA_PREFIX=...
GCS_KEY_FILE=/path/to/service-account.json

# Pipeline config
CUSTOMER_LIST=brand-a,brand-b,brand-c
DB_TABLE_STAGING=staging_table_name
DB_TABLE_DISPATCHER=dispatcher_table_name
DB_TABLE_SUMMARY=summary_output_table
```

### 3. Build and run

```bash
docker build -t availability-pipeline .
docker run --env-file .env availability-pipeline
```

---

## How the Pipeline Runs

```
for each customer in CUSTOMER_LIST:
    ├── get_all_mapping()        → load OEM / location / product mapping tables from GCS
    ├── db.read_from_gcs()       → load 180 days of availability Parquet data
    ├── db.read_data_from_jdbc() → load today's live staging data from MySQL
    ├── enrich both datasets with mapping joins
    └── for each DATE_RANGE in [0, 7, 30, 90]:
            for each ENTITY_TYPE:
                compute metric → append to result_dict
    └── upload_to_summary_database() → write results to MySQL analytics table
```

---

## Environment Variables Reference

| Variable | Description |
|---|---|
| `PROD_DB_*` | Production MySQL connection (data source) |
| `SUMMARY_DB_*` | Analytics MySQL connection (output target) |
| `V5_DB_*` | V5 production MySQL (used by `main_credentials.py`) |
| `GCS_BUCKET_NAME` | GCS bucket containing availability Parquet files |
| `GCS_DATA_PREFIX` | Folder prefix inside the bucket |
| `GCS_KEY_FILE` | Path to GCP service account JSON key file |
| `CUSTOMER_LIST` | Comma-separated list of customer slugs to process |
| `DB_TABLE_STAGING` | MySQL table with today's live scraper data |
| `DB_TABLE_DISPATCHER` | MySQL table with dispatcher pincode mappings |
| `DB_TABLE_SUMMARY` | MySQL table to write computed summaries into |
