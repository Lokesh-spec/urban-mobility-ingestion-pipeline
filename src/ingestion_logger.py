import logging
import json

def get_logger(name: str = "urban-mobility-ingestion"):
    logger = logging.getLogger(name)

    if not logger.handlers:
        handler = logging.StreamHandler()

        formatter = logging.Formatter(
            fmt='%(message)s'
        )
        handler.setFormatter(formatter)

        logger.addHandler(handler)
        logger.setLevel(logging.INFO)

    return logger


def log_info(logger, message: str, **kwargs):
    payload = {
        "severity": "INFO",
        "message": message,
        **kwargs
    }
    logger.info(json.dumps(payload))


def log_warning(logger, message: str, **kwargs):
    payload = {
        "severity": "WARNING",
        "message": message,
        **kwargs
    }
    logger.warning(json.dumps(payload))


def log_error(logger, message: str, **kwargs):
    payload = {
        "severity": "ERROR",
        "message": message,
        **kwargs
    }
    logger.error(json.dumps(payload))


def log_exception(logger, message: str, **kwargs):
    payload = {
        "severity": "ERROR",
        "message": message,
        **kwargs
    }
    logger.exception(json.dumps(payload))