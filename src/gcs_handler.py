from src.ingestion_logger import get_logger, log_info, log_error

logger = get_logger(__name__)


def gcs_uri_generator(bucket: str, file_name: str) -> str:
    # ---- Validate inputs ----
    if not bucket or not file_name:
        log_error(
            logger,
            "Invalid input for GCS URI generation",
            bucket=bucket,
            file_name=file_name
        )
        raise ValueError("Bucket and file_name must be provided")

    # ---- Normalize file path ----
    normalized_file_name = file_name.lstrip("/")

    # ---- Build URI ----
    gcs_uri = f"gs://{bucket}/{normalized_file_name}"

    # ---- Log result ----
    log_info(
        logger,
        "Generated GCS URI",
        bucket=bucket,
        file_name=normalized_file_name,
        gcs_uri=gcs_uri
    )

    return gcs_uri