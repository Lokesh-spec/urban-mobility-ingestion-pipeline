"""
BigQuery Taxi Trip Data Loader
Loads CSV data from GCS to BigQuery with proper type casting and auto-ingestion timestamp
"""

import uuid
from time import sleep
from google.cloud import bigquery
from google.cloud.exceptions import NotFound
from google.api_core.exceptions import ServiceUnavailable, InternalServerError

from src.utils import get_bq_client
from src.ingestion_logger import get_logger, log_info, log_warning, log_error, log_exception

logger = get_logger(__name__)

# =============================================================================
# CONFIGURATION
# =============================================================================

MAX_RETRIES = 3
BASE_DELAY = 2

# =============================================================================
# SCHEMA DEFINITIONS
# =============================================================================

SCHEMA = [
    bigquery.SchemaField("trip_id", "STRING"),
    bigquery.SchemaField("taxi_id", "STRING"),
    bigquery.SchemaField("trip_start_timestamp", "TIMESTAMP"),
    bigquery.SchemaField("trip_end_timestamp", "TIMESTAMP"),
    bigquery.SchemaField("trip_seconds", "INT64"),
    bigquery.SchemaField("trip_miles", "FLOAT64"),
    bigquery.SchemaField("pickup_census_tract", "STRING"),
    bigquery.SchemaField("dropoff_census_tract", "STRING"),
    bigquery.SchemaField("pickup_community_area", "FLOAT64"),
    bigquery.SchemaField("dropoff_community_area", "FLOAT64"),
    bigquery.SchemaField("fare", "FLOAT64"),
    bigquery.SchemaField("tips", "FLOAT64"),
    bigquery.SchemaField("tolls", "FLOAT64"),
    bigquery.SchemaField("extras", "FLOAT64"),
    bigquery.SchemaField("trip_total", "FLOAT64"),
    bigquery.SchemaField("payment_type", "STRING"),
    bigquery.SchemaField("company", "STRING"),
    bigquery.SchemaField("pickup_centroid_latitude", "FLOAT64"),
    bigquery.SchemaField("pickup_centroid_longitude", "FLOAT64"),
    bigquery.SchemaField("pickup_centroid_location", "GEOGRAPHY"),
    bigquery.SchemaField("dropoff_centroid_latitude", "FLOAT64"),
    bigquery.SchemaField("dropoff_centroid_longitude", "FLOAT64"),
    bigquery.SchemaField("dropoff_centroid_location", "GEOGRAPHY"),
    bigquery.SchemaField("date_only", "DATE"),
    bigquery.SchemaField("ingestion_ts", "TIMESTAMP", default_value_expression="CURRENT_TIMESTAMP()")
]

RAW_SCHEMA = [
    bigquery.SchemaField(field.name, "STRING") 
    for field in SCHEMA 
    if field.name != "ingestion_ts"
]

# =============================================================================
# RESULT CLASS
# =============================================================================

class ELTJobResult:
    def __init__(self, output_rows: int, status: str = "success"):
        self.output_rows = output_rows
        self.status = status

# =============================================================================
# MAIN LOADING FUNCTION
# =============================================================================

def load_gcs_to_bigquery(
    project_id: str,
    dataset_id: str,
    table_name: str,
    gcs_uri: str
) -> ELTJobResult:
    """
    Loads a CSV from GCS to BigQuery via staging table with type casting.
    """
    target_table_id = f"{project_id}.{dataset_id}.{table_name}"
    staging_table_id = f"{project_id}.{dataset_id}.{table_name}_staging_{uuid.uuid4().hex[:8]}"
    client = get_bq_client()

    # 1. Ensure target table exists
    try:
        table = client.get_table(target_table_id)
        log_info(logger, "Target table exists", table_id=target_table_id)
        existing_columns = [field.name for field in table.schema]
        if "ingestion_ts" not in existing_columns:
            log_warning(logger, "Adding ingestion_ts column to existing table", table_id=target_table_id)
            alter_query = f"ALTER TABLE `{target_table_id}` ADD COLUMN ingestion_ts TIMESTAMP DEFAULT CURRENT_TIMESTAMP()"
            client.query(alter_query).result()
    except NotFound:
        log_warning(logger, "Target table not found, creating new table", table_id=target_table_id)
        table = bigquery.Table(target_table_id, schema=SCHEMA)
        table.time_partitioning = bigquery.TimePartitioning(
            type_=bigquery.TimePartitioningType.DAY,
            field="date_only",
            require_partition_filter=True
        )
        table.description = "Raw Taxi Trip Records with Auto-Ingestion Timestamp"
        client.create_table(table)

    # 2. Configure load job
    job_config = bigquery.LoadJobConfig(
        schema=RAW_SCHEMA,
        source_format=bigquery.SourceFormat.CSV,
        skip_leading_rows=1,
        ignore_unknown_values=True,
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        create_disposition=bigquery.CreateDisposition.CREATE_IF_NEEDED,
        encoding="UTF-8"
    )
    job_config.labels = {"pipeline": "taxi_ingestion", "layer": "staging"}

    try:
        # 3. Load to Staging
        for attempt in range(MAX_RETRIES):
            try:
                log_info(logger, "Starting BQ Staging load", gcs_uri=gcs_uri, table_id=staging_table_id, attempt=attempt)
                load_job = client.load_table_from_uri(gcs_uri, staging_table_id, job_config=job_config)
                result = load_job.result()
                if result.errors:
                    raise RuntimeError(f"Staging load errors: {result.errors}")
                break
            except (ServiceUnavailable, InternalServerError) as e:
                if attempt == MAX_RETRIES - 1:
                    raise
                sleep(BASE_DELAY * (2 ** attempt))

        # 4. ELT Transformation
        insert_query = f"""
            INSERT INTO `{target_table_id}` (
                trip_id, taxi_id, trip_start_timestamp, trip_end_timestamp, 
                trip_seconds, trip_miles, pickup_census_tract, dropoff_census_tract, 
                pickup_community_area, dropoff_community_area, fare, tips, tolls, 
                extras, trip_total, payment_type, company,
                pickup_centroid_latitude, pickup_centroid_longitude, 
                pickup_centroid_location, dropoff_centroid_latitude, 
                dropoff_centroid_longitude, dropoff_centroid_location, date_only
            )
            SELECT
                NULLIF(TRIM(trip_id), ''), NULLIF(TRIM(taxi_id), ''),
                COALESCE(SAFE_CAST(NULLIF(TRIM(trip_start_timestamp), '') AS TIMESTAMP),
                         SAFE.PARSE_TIMESTAMP('%m/%d/%Y %I:%M:%S %p', NULLIF(TRIM(trip_start_timestamp), ''))),
                COALESCE(SAFE_CAST(NULLIF(TRIM(trip_end_timestamp), '') AS TIMESTAMP),
                         SAFE.PARSE_TIMESTAMP('%m/%d/%Y %I:%M:%S %p', NULLIF(TRIM(trip_end_timestamp), ''))),
                SAFE_CAST(REPLACE(NULLIF(TRIM(trip_seconds), ''), ',', '') AS INT64),
                SAFE_CAST(REPLACE(NULLIF(TRIM(trip_miles), ''), ',', '') AS FLOAT64),
                NULLIF(TRIM(pickup_census_tract), ''), NULLIF(TRIM(dropoff_census_tract), ''),
                SAFE_CAST(REPLACE(NULLIF(TRIM(pickup_community_area), ''), ',', '') AS FLOAT64),
                SAFE_CAST(REPLACE(NULLIF(TRIM(dropoff_community_area), ''), ',', '') AS FLOAT64),
                SAFE_CAST(REPLACE(REPLACE(NULLIF(TRIM(fare), ''), '$', ''), ',', '') AS FLOAT64),
                SAFE_CAST(REPLACE(REPLACE(NULLIF(TRIM(tips), ''), '$', ''), ',', '') AS FLOAT64),
                SAFE_CAST(REPLACE(REPLACE(NULLIF(TRIM(tolls), ''), '$', ''), ',', '') AS FLOAT64),
                SAFE_CAST(REPLACE(REPLACE(NULLIF(TRIM(extras), ''), '$', ''), ',', '') AS FLOAT64),
                SAFE_CAST(REPLACE(REPLACE(NULLIF(TRIM(trip_total), ''), '$', ''), ',', '') AS FLOAT64),
                NULLIF(TRIM(payment_type), ''), NULLIF(TRIM(company), ''),
                SAFE_CAST(NULLIF(TRIM(pickup_centroid_latitude), '') AS FLOAT64),
                SAFE_CAST(NULLIF(TRIM(pickup_centroid_longitude), '') AS FLOAT64),
                SAFE.ST_GEOGFROMTEXT(NULLIF(TRIM(pickup_centroid_location), '')),
                SAFE_CAST(NULLIF(TRIM(dropoff_centroid_latitude), '') AS FLOAT64),
                SAFE_CAST(NULLIF(TRIM(dropoff_centroid_longitude), '') AS FLOAT64),
                SAFE.ST_GEOGFROMTEXT(NULLIF(TRIM(dropoff_centroid_location), '')),
                SAFE_CAST(DATE(date_only) AS DATE)
            FROM `{staging_table_id}`
        """
        query_job = client.query(insert_query)
        query_job.result()
        affected_rows = query_job.num_dml_affected_rows
        log_info(logger, "ELT transformation completed", affected_rows=affected_rows)
        return ELTJobResult(output_rows=affected_rows, status="success")

    except Exception as e:
        log_exception(logger, "Fatal load job error", table_id=target_table_id, error=str(e))
        raise
    finally:
        try:
            client.delete_table(staging_table_id, not_found_ok=True)
        except Exception as e:
            log_warning(logger, "Failed to delete staging table", table_id=staging_table_id, error=str(e))
