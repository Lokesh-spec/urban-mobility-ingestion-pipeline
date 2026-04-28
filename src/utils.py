from google.cloud import bigquery
from datetime import datetime

from src.ingestion_logger import get_logger, log_info, log_warning, log_error, log_exception

logger = get_logger(__name__)


def get_bq_client():
    log_info(logger, "Creating BigQuery client")
    return bigquery.Client()


def create_metadata_table_if_not_exists(client, table_id):
    log_info(logger, "Checking metadata table existence", table_id=table_id)

    table = bigquery.Table(table_id, schema=[
        bigquery.SchemaField("file_name", "STRING"),
        bigquery.SchemaField("gcs_uri", "STRING"),
        bigquery.SchemaField("status", "STRING"),
        bigquery.SchemaField("ingestion_ts", "TIMESTAMP"),
        bigquery.SchemaField("error_message", "STRING"),
        bigquery.SchemaField("target_table", "STRING"),
    ])

    try:
        client.get_table(table_id)

        log_info(
            logger,
            "Metadata table already exists",
            table_id=table_id
        )

    except Exception:
        log_warning(
            logger,
            "Metadata table not found, creating",
            table_id=table_id
        )

        try:
            client.create_table(table)

            log_info(
                logger,
                "Metadata table created",
                table_id=table_id
            )

        except Exception as e:
            log_exception(
                logger,
                "Failed to create metadata table",
                table_id=table_id,
                error=str(e)
            )
            raise


def is_file_processed(client, table_id, file_name):
    log_info(
        logger,
        "Checking idempotency",
        file_name=file_name,
        table_id=table_id
    )

    query = f"""
        SELECT COUNT(1) as cnt
        FROM `{table_id}`
        WHERE file_name = @file_name
          AND status = 'SUCCESS'
    """

    try:
        job = client.query(
            query,
            job_config=bigquery.QueryJobConfig(
                query_parameters=[
                    bigquery.ScalarQueryParameter("file_name", "STRING", file_name)
                ]
            ),
        )

        result = list(job.result())[0]
        processed = result.cnt > 0

        log_info(
            logger,
            "Idempotency check result",
            file_name=file_name,
            already_processed=processed
        )

        return processed

    except Exception as e:
        log_exception(
            logger,
            "Failed during idempotency check",
            file_name=file_name,
            error=str(e)
        )
        raise


def _insert_metadata(client, table_id, row):
    log_info(
        logger,
        "Inserting metadata",
        table_id=table_id,
        file_name=row.get("file_name"),
        status=row.get("status")
    )

    try:
        errors = client.insert_rows_json(table_id, [row])

        if errors:
            log_error(
                logger,
                "Metadata insert returned errors",
                errors=errors,
                row=row
            )
            raise RuntimeError(f"Metadata insert failed: {errors}")

        log_info(
            logger,
            "Metadata inserted successfully",
            file_name=row.get("file_name"),
            status=row.get("status")
        )

    except Exception as e:
        log_exception(
            logger,
            "Metadata insert failed",
            table_id=table_id,
            error=str(e),
            row=row
        )
        raise