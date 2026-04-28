import os
import functions_framework
from datetime import datetime

from src.gcs_handler import gcs_uri_generator
from src.bq_loader import load_gcs_to_bigquery
from src.utils import (
    create_metadata_table_if_not_exists,
    get_bq_client,
    is_file_processed,
    _insert_metadata
)
from src.ingestion_logger import get_logger, log_info, log_warning, log_error, log_exception

logger = get_logger(__name__)


@functions_framework.cloud_event
def ingest_to_bq(cloud_event):

    data = cloud_event.data

    bucket = data.get("bucket")
    file_name = data.get("name")

    # ---- Event received ----
    log_info(
        logger,
        "Event received",
        bucket=bucket,
        file_name=file_name
    )

    # ---- Filter only relevant files ----
    if not file_name.startswith("taxi/"):
        log_warning(
            logger,
            "Skipping non-taxi file",
            file_name=file_name
        )
        return

    # ---- Env variables ----
    project_id = os.environ.get("PROJECT_ID")
    dataset_id = os.environ.get("DATASET_ID")
    table_id = os.environ.get("TABLE_ID")

    if not all([project_id, dataset_id, table_id]):
        log_error(
            logger,
            "Missing environment variables",
            project_id=project_id,
            dataset_id=dataset_id,
            table_id=table_id
        )
        raise ValueError("Missing required environment variables")

    # ---- Build GCS URI ----
    gcs_uri = gcs_uri_generator(bucket, file_name)

    log_info(
        logger,
        "Generated GCS URI",
        gcs_uri=gcs_uri
    )

    client = get_bq_client()
    metadata_table_id = f"{project_id}.{dataset_id}.ingestion_metadata"

    # ---- Ensure metadata table exists ----
    log_info(
        logger,
        "Ensuring metadata table exists",
        metadata_table=metadata_table_id
    )
    create_metadata_table_if_not_exists(client, metadata_table_id)

    # ---- Idempotency check ----
    if is_file_processed(client, metadata_table_id, file_name):
        log_warning(
            logger,
            "File already processed, skipping",
            file_name=file_name
        )
        return

    job_result = None

    try:
        # ---- Load to BigQuery ----
        log_info(
            logger,
            "Starting BigQuery load",
            gcs_uri=gcs_uri,
            target_table=table_id
        )

        job_result = load_gcs_to_bigquery(
            project_id,
            dataset_id,
            table_id,
            gcs_uri
        )

        log_info(
            logger,
            "BigQuery load completed",
            rows_loaded=getattr(job_result, "output_rows", None)
        )

        # ---- Success metadata ----
        _insert_metadata(client, metadata_table_id, {
            "file_name": file_name,
            "gcs_uri": gcs_uri,
            "status": "SUCCESS",
            "ingestion_ts": datetime.utcnow().isoformat(),
            "error_message": None,
            "target_table": table_id,
        })

        log_info(
            logger,
            "Metadata inserted",
            status="SUCCESS",
            file_name=file_name
        )

    except Exception as e:
        log_exception(
            logger,
            "Error during BigQuery load",
            file_name=file_name,
            gcs_uri=gcs_uri,
            error=str(e)
        )

        # ---- Failure metadata ----
        _insert_metadata(client, metadata_table_id, {
            "file_name": file_name,
            "gcs_uri": gcs_uri,
            "status": "FAILED",
            "ingestion_ts": datetime.utcnow().isoformat(),
            "error_message": str(e),
            "target_table": table_id,
        })

        raise

    # ---- Final log ----
    if job_result:
        log_info(
            logger,
            "Load completed successfully",
            rows_loaded=getattr(job_result, "output_rows", None),
            target_table=table_id
        )