# Urban Mobility Ingestion Pipeline

Automated data ingestion pipeline for Chicago taxi trip data from Google Cloud Storage to BigQuery. Built as a serverless Cloud Function with idempotency checks, retry logic, and comprehensive audit logging.

## Overview

This pipeline serves as the **bronze layer** in a medallion architecture, automatically ingesting raw taxi trip data files uploaded to GCS and loading them into BigQuery for downstream analytics.

## Features

- **Event-driven**: Triggered automatically when new files land in GCS buckets
- **Idempotent**: Prevents duplicate processing via metadata tracking table
- **Resilient**: Implements exponential backoff retry logic for transient failures
- **Partitioned**: BigQuery tables partitioned by date (150-day retention)
- **Observable**: Structured JSON logging to Cloud Logging with audit trail
- **Multi-environment**: CI/CD pipeline deploys to dev, staging, and production

## Architecture

```
GCS Upload → Cloud Function → BigQuery
                ↓
        Metadata Table (audit log)
```

### Pipeline Flow

1. File uploaded to GCS bucket triggers Cloud Function
2. Filter: Only process files with `taxi/` prefix
3. Check idempotency (skip if already processed successfully)
4. Create BigQuery table if not exists (with partitioning schema)
5. Load CSV data from GCS to BigQuery
6. Record success/failure in metadata table
7. Raise exception on failure (for alerting/retry)

## Project Structure

```
urban-mobility-ingestion-pipeline/
├── main.py                    # Cloud Function entry point
├── requirements.txt           # Python dependencies
├── pyproject.toml            # Project metadata
├── .env.example              # Environment variables template
├── .gitlab-ci.yml            # CI/CD configuration
├── src/
│   ├── config.py             # Configuration management
│   ├── ingestion_logger.py   # Structured logging utilities
│   ├── gcs_handler.py        # GCS URI generator
│   ├── bq_loader.py          # BigQuery loader with schema & retry
│   └── utils.py              # Metadata table & idempotency
├── sql/
│   └── ddl/
│       └── create_ingestion_log.sql
└── tests/
    └── test_ingestion.py
```

## Data Schema

The pipeline ingests taxi trip data with the following schema:

| Field | Type | Description |
|-------|------|-------------|
| trip_id | STRING | Unique trip identifier |
| taxi_id | STRING | Vehicle identifier |
| trip_start_timestamp | TIMESTAMP | Trip start time (Partition Key) |
| trip_end_timestamp | TIMESTAMP | Trip end time |
| trip_seconds | INT64 | Trip duration |
| trip_miles | FLOAT64 | Trip distance |
| pickup_census_tract / dropoff_census_tract | STRING | Census tract codes |
| pickup_community_area / dropoff_community_area | INT64 | Community area IDs |
| fare, tips, tolls, extras | FLOAT64 | Fare components |
| trip_total | FLOAT64 | Total amount |
| payment_type | STRING | Payment method |
| company | STRING | Taxi company |
| pickup_centroid_latitude / dropoff_centroid_latitude | FLOAT64 | GPS coordinates (lat) |
| pickup_centroid_longitude / dropoff_centroid_longitude | FLOAT64 | GPS coordinates (long) |
| pickup_centroid_location / dropoff_centroid_location | GEOGRAPHY | Spatial point (WKT) |

## Getting Started

### Prerequisites

- Python 3.10.13+
- Google Cloud SDK
- GCP project with BigQuery and GCS enabled
- Service account with appropriate permissions

### Local Development

1. Clone the repository:
   ```bash
   git clone <repository-url>
   cd urban-mobility-ingestion-pipeline
   ```

2. Install dependencies:
   ```bash
   pip install -r requirements.txt
   ```

3. Set environment variables:
   ```bash
   export PROJECT_ID=your-project-id
   export DATASET_ID=your-dataset
   export TABLE_ID=your-table
   ```

4. Run locally with Functions Framework:
   ```bash
   functions-framework --target=ingest_to_bq --debug
   ```

### Testing

```bash
pytest tests/
```

## Deployment

The pipeline deploys via GitLab CI/CD to three environments:

| Environment | Branch | Function Name | Bucket | Dataset |
|-------------|--------|---------------|--------|---------|
| Dev | `develop` | `urban-mobility-ingestion-fn-dev` | `urban-mobility-raw-dev-us1` | `raw_urban_mobility_dev` |
| Staging | `staging` | `urban-mobility-ingestion-fn-staging` | `urban-mobility-raw-staging-us1` | `raw_urban_mobility_staging` |
| Prod | `main` | `urban-mobility-ingestion-fn` | `urban-mobility-raw-prod-us1` | `raw_urban_mobility_prod` |

### Manual Deployment

```bash
gcloud functions deploy urban-mobility-ingestion-fn \
  --gen2 \
  --runtime=python310 \
  --region=us-central1 \
  --source=. \
  --entry-point=ingest_to_bq \
  --trigger-event-filter="bucket=your-bucket" \
  --trigger-event-type="google.cloud.storage.object.v1.finalized" \
  --trigger-location="us-central1" \
  --set-env-vars="PROJECT_ID=your-project,DATASET_ID=your-dataset,TABLE_ID=your-table"
```

## Metadata Tables

### Ingestion Log Table

Tracks all ingestion attempts for audit and idempotency:

```sql
CREATE TABLE dataset.ingestion_log (
  file_name STRING,
  gcs_uri STRING,
  status STRING,
  ingestion_timestamp TIMESTAMP,
  error_message STRING
);
```

See `sql/ddl/create_ingestion_log.sql` for full DDL.

## Monitoring

- **Cloud Logging**: Filter by severity or custom fields
- **Metadata Table**: Query `ingestion_log` for success/failure rates
- **Error Handling**: Failed ingestions raise exceptions for alerting

## Troubleshooting & Known Issues

### The "Silent Error" (Instant Partition Expiration)
**Symptom**: Pipeline logs show the ingestion was successful and inserted thousands of rows (`num_dml_affected_rows` > 0), but the BigQuery table appears completely empty when queried.
**Cause**: The table was originally created with a `time_partitioning.expiration_ms` set to 150 days. Since the Chicago Taxi dataset contains historical data (e.g., from January 2020), BigQuery mapped the rows into a 2020 partition, evaluated that the partition was older than 150 days, and **instantly deleted the partition** as garbage collection the millisecond it was created.
**Fix applied**: Removed the `expiration_ms` setting from the `TimePartitioning` configuration in `src/bq_loader.py` to allow historical data retention.

### Data Type Casting Failures (NULLs)
**Symptom**: Rows are successfully inserted, but metrics columns (like `fare`, `trip_total`) or timestamp columns (`trip_start_timestamp`) evaluate to `NULL`.
**Cause**: The raw CSV data contains non-standard formatting such as dollar signs (`$5.75`), commas (`"1,277"`), and AM/PM datetime strings (`01/01/2020 11:45:00 PM`), causing standard BigQuery `SAFE_CAST` functions to fail.
**Fix applied**: An Extract-Load-Transform (ELT) pattern was introduced. The raw CSV is first loaded entirely as `STRING` types into a temporary staging table, and then an `INSERT INTO ... SELECT` query cleans the data using `REPLACE` (to strip `$` and `,`) and `SAFE.PARSE_TIMESTAMP` before loading it into the final destination table.

## Dependencies

```txt
functions-framework==3.*
google-cloud-bigquery
google-cloud-storage
```

## License

MIT
