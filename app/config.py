import logging
import math
import os


LOG_LEVEL_ENV = "LOG_LEVEL"
WORKER_HEARTBEAT_INTERVAL_ENV = "WORKER_HEARTBEAT_INTERVAL_SECONDS"
WORKER_OFFLINE_TIMEOUT_ENV = "WORKER_OFFLINE_TIMEOUT_SECONDS"


def configured_log_level() -> int:
    level_name = os.getenv(LOG_LEVEL_ENV, "INFO").strip().upper()
    level = getattr(logging, level_name, None)
    if not isinstance(level, int):
        raise ValueError(f"{LOG_LEVEL_ENV} must be a valid logging level")
    return level


def positive_float_setting(name: str, default: float) -> float:
    raw_value = os.getenv(name)
    try:
        value = default if raw_value is None else float(raw_value)
    except ValueError as exc:
        raise ValueError(f"{name} must be a positive finite number") from exc

    if not math.isfinite(value) or value <= 0:
        raise ValueError(f"{name} must be a positive finite number")
    return value


def worker_heartbeat_interval() -> float:
    return positive_float_setting(WORKER_HEARTBEAT_INTERVAL_ENV, 10.0)


def worker_offline_timeout() -> float:
    return positive_float_setting(WORKER_OFFLINE_TIMEOUT_ENV, 30.0)
