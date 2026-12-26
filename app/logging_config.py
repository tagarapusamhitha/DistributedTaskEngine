import json
import logging
import traceback
from datetime import datetime, timezone
from typing import Any

from app.config import configured_log_level


_HANDLER_MARKER = "_distributed_task_engine_json"
_CONTEXT_FIELDS = (
    "event",
    "task_id",
    "worker_id",
    "priority",
    "retry_count",
    "max_retries",
    "task_count",
    "delay_seconds",
    "duration_ms",
    "error_type",
    "queue",
    "process_id",
    "host_name",
    "signal",
)


class JsonLogFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "timestamp": datetime.fromtimestamp(
                record.created,
                timezone.utc,
            ).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        for field in _CONTEXT_FIELDS:
            value = getattr(record, field, None)
            if value is not None:
                payload[field] = value

        if record.exc_info:
            exception_type, _, traceback_object = record.exc_info
            payload["exception_type"] = (
                exception_type.__name__ if exception_type is not None else "Exception"
            )
            if traceback_object is not None:
                frames = traceback.extract_tb(traceback_object)
                payload["traceback"] = "\n".join(
                    f'  File "{frame.filename}", line {frame.lineno}, '
                    f"in {frame.name}"
                    for frame in frames
                )

        return json.dumps(payload, ensure_ascii=False, separators=(",", ":"))


def configure_logging() -> None:
    root_logger = logging.getLogger()
    root_logger.setLevel(configured_log_level())

    if any(getattr(handler, _HANDLER_MARKER, False) for handler in root_logger.handlers):
        return

    handler = logging.StreamHandler()
    handler.setFormatter(JsonLogFormatter())
    setattr(handler, _HANDLER_MARKER, True)
    root_logger.addHandler(handler)
