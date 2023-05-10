"""Structured logging configuration for Spark ETL jobs."""

import logging
import sys
import json
from datetime import datetime, timezone
from typing import Optional


class JSONFormatter(logging.Formatter):
    """Emit log records as JSON for structured log aggregation."""

    def format(self, record: logging.LogRecord) -> str:
        log_entry = {
            "timestamp": datetime.fromtimestamp(record.created, tz=timezone.utc).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
            "module": record.module,
            "function": record.funcName,
            "line": record.lineno,
        }
        if record.exc_info and record.exc_info[0] is not None:
            log_entry["exception"] = self.formatException(record.exc_info)
        # Include extra fields passed via the `extra` kwarg
        for key in ("job_name", "environment", "run_id", "table", "partition"):
            if hasattr(record, key):
                log_entry[key] = getattr(record, key)
        return json.dumps(log_entry)


def get_logger(
    name: str,
    level: int = logging.INFO,
    json_output: bool = False,
    log_file: Optional[str] = None,
) -> logging.Logger:
    """Create a configured logger instance.

    Args:
        name: Logger name, typically __name__.
        level: Logging level.
        json_output: If True, use JSON formatter.
        log_file: Optional file path for log output.

    Returns:
        Configured logging.Logger.
    """
    logger = logging.getLogger(name)
    if logger.handlers:
        return logger

    logger.setLevel(level)
    logger.propagate = False

    formatter: logging.Formatter
    if json_output:
        formatter = JSONFormatter()
    else:
        formatter = logging.Formatter(
            fmt="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
            datefmt="%Y-%m-%d %H:%M:%S",
        )

    console_handler = logging.StreamHandler(sys.stdout)
    console_handler.setLevel(level)
    console_handler.setFormatter(formatter)
    logger.addHandler(console_handler)

    if log_file:
        file_handler = logging.FileHandler(log_file)
        file_handler.setLevel(level)
        file_handler.setFormatter(formatter)
        logger.addHandler(file_handler)

    return logger


class JobLogger:
    """Context-aware logger for ETL jobs that injects job metadata."""

    def __init__(self, job_name: str, environment: str, run_id: str):
        self._logger = get_logger(f"etl.{job_name}", json_output=True)
        self._extra = {
            "job_name": job_name,
            "environment": environment,
            "run_id": run_id,
        }

    def info(self, msg: str, **kwargs):
        self._logger.info(msg, extra={**self._extra, **kwargs})

    def warning(self, msg: str, **kwargs):
        self._logger.warning(msg, extra={**self._extra, **kwargs})

    def error(self, msg: str, **kwargs):
        self._logger.error(msg, extra={**self._extra, **kwargs})

    def log_metrics(self, metrics: dict):
        self._logger.info(
            "Job metrics: %s", json.dumps(metrics), extra=self._extra
        )
