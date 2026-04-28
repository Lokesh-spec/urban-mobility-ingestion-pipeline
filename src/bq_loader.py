from time import sleep
from google.cloud import bigquery
from google.cloud.bigquery.job import LoadJob
from google.cloud.exceptions import NotFound
from google.api_core.exceptions import ServiceUnavailable, InternalServerError

from src.utils import get_bq_client
from src.ingestion_logger import get_logger, log_info, log_warning, log_error, log_exception

logger = get_logger(__name__)

# FULL SCHEMA - Used for Table Creation
SCHEMA = [
    bigquery.SchemaField("Trip_ID", "STRING"),
    bigquery.SchemaField("Taxi_ID", "STRING"),
    bigquery.SchemaField("Trip_Start_Timestamp", "STRING"),
    bigquery.SchemaField("Trip_End_Timestamp", "STRING"),
    bigquery.SchemaField("Trip_Seconds", "STRING"),
    bigquery.SchemaField("Trip_Miles", "FLOAT64"),
    bigquery.SchemaField("Pickup_Census_Tract", "FLOAT64"),
    bigquery.SchemaField("Dropoff_Census_Tract", "FLOAT64"),
    bigquery.SchemaField("Pickup_Community_Area", "FLOAT64"),
    bigquery.SchemaField("Dropoff_Community_Area", "FLOAT64"),
    bigquery.SchemaField("Fare", "STRING"),
    bigquery.SchemaField("Tips", "STRING"),
    bigquery.SchemaField("Tolls", "STRING"),
    bigquery.SchemaField("Extras", "STRING"),
    bigquery.SchemaField("Trip_Total", "STRING"),
    bigquery.SchemaField("Payment_Type", "STRING"),
    bigquery.SchemaField("Company", "STRING"),
    bigquery.SchemaField("Pickup_Centroid_Latitude", "FLOAT64"),
    bigquery.SchemaField("Pickup_Centroid_Longitude", "FLOAT64"),
    bigquery.SchemaField("Pickup_Centroid_Location", "STRING"),
    bigquery.SchemaField("Dropoff_Centroid_Latitude", "FLOAT64"),
    bigquery.SchemaField("Dropoff_Centroid_Longitude", "FLOAT64"),
    bigquery.SchemaField("Dropoff_Centroid_Location", "STRING"),
    bigquery.SchemaField("date_only", "DATE"),
    bigquery.SchemaField(
        "ingestion_ts", 
        "TIMESTAMP", 
        default_value_expression="CURRENT_TIMESTAMP()"
    ),
]

# LOAD SCHEMA - Used for Load Job (Matches the 24 columns in CSV)
# We exclude ingestion_ts so BQ triggers the default value instead of seeing a 'Null'
LOAD_SCHEMA = SCHEMA[:-1] 

MAX_RETRIES = 3
BASE_DELAY = 2

def load_gcs_to_bigquery(
    project_id: str,
    dataset_id: str,
    table_name: str,
    gcs_uri: str
) -> LoadJob:
    """
    Loads a CSV from GCS to a partitioned BigQuery table.
    Excluding ingestion_ts from LOAD_SCHEMA forces BQ to use the default value expression.
    """

    table_id = f"{project_id}.{dataset_id}.{table_name}"
    client = get_bq_client()

    # 1. Ensure table exists with the FULL SCHEMA
    try:
        client.get_table(table_id)
        log_info(logger, "Table exists", table_id=table_id)
    except NotFound:
        log_warning(logger, "Table not found, creating new table", table_id=table_id)
        try:
            table = bigquery.Table(table_id, schema=SCHEMA)
            
            table.time_partitioning = bigquery.TimePartitioning(
                type_=bigquery.TimePartitioningType.DAY,
                field="date_only",
                require_partition_filter=True,
                expiration_ms=150 * 24 * 60 * 60 * 1000 
            )
            
            table.description = "Raw Taxi Trip Records with Auto-Ingestion Timestamp"
            client.create_table(table)
            log_info(logger, "Table created successfully", table_id=table_id)
        except Exception as e:
            log_exception(logger, "Failed to create table", table_id=table_id, error=str(e))
            raise

    # 2. Configure load job using the LOAD_SCHEMA (24 columns)
    job_config = bigquery.LoadJobConfig(
        schema=LOAD_SCHEMA, 
        source_format=bigquery.SourceFormat.CSV,
        skip_leading_rows=1,
        write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
        # Set to NEVER because we handle creation explicitly above
        create_disposition=bigquery.CreateDisposition.CREATE_NEVER,
        encoding="UTF-8"
    )

    job_config.labels = {
        "pipeline": "taxi_ingestion",
        "layer": "bronze"
    }

    # 3. Load with retry logic
    for attempt in range(MAX_RETRIES):
        try:
            log_info(logger, "Starting BQ load", gcs_uri=gcs_uri, table_id=table_id, attempt=attempt)

            load_job = client.load_table_from_uri(gcs_uri, table_id, job_config=job_config)
            result = load_job.result() 

            log_info(
                logger,
                "Load job completed",
                job_id=result.job_id,
                output_rows=result.output_rows
            )

            if result.errors:
                log_error(logger, "Load job had errors", errors=result.errors)
                raise RuntimeError(result.errors)

            return result

        except (ServiceUnavailable, InternalServerError) as e:
            if attempt == MAX_RETRIES - 1: raise
            log_warning(logger, "Retrying due to service error", error=str(e))
            sleep(BASE_DELAY * (2 ** attempt))
        except Exception as e:
            log_exception(logger, "Fatal load job error", table_id=table_id, error=str(e))
            raise
