"""Environment-driven configuration for services."""

from __future__ import annotations

import os
from collections.abc import Mapping

from pydantic import BaseModel, ConfigDict, Field, field_validator

from shared.bus.subjects import DEFAULT_SUBJECT_PREFIX, validate_subject_prefix
from shared.service.metrics import normalize_metrics_path_prefix

_ALLOWED_LOG_LEVELS = {"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"}


def _parse_int(source: Mapping[str, str], name: str) -> int | None:
    raw = source.get(name)
    if raw is None or raw == "":
        return None
    try:
        return int(raw)
    except ValueError as exc:
        raise ValueError(f"invalid {name}={raw!r}: {exc}") from exc


def _parse_float(source: Mapping[str, str], name: str) -> float | None:
    raw = source.get(name)
    if raw is None or raw == "":
        return None
    try:
        return float(raw)
    except ValueError as exc:
        raise ValueError(f"invalid {name}={raw!r}: {exc}") from exc


def _parse_bool(source: Mapping[str, str], name: str) -> bool | None:
    raw = source.get(name)
    if raw is None or raw == "":
        return None
    normalized = raw.strip().lower()
    if normalized in {"1", "true", "yes", "on"}:
        return True
    if normalized in {"0", "false", "no", "off"}:
        return False
    raise ValueError(f"invalid {name}={raw!r}: expected a boolean")


class ServiceConfig(BaseModel):
    """Contract configuration loaded exclusively from environment variables."""

    model_config = ConfigDict(frozen=True)

    service_name: str = Field(pattern=r"^[a-z][a-z0-9_-]*$")
    nats_url: str = "nats://127.0.0.1:4222"
    subject_prefix: str = DEFAULT_SUBJECT_PREFIX
    log_level: str = "INFO"
    metrics_host: str = "127.0.0.1"
    metrics_port: int = Field(default=9100, ge=1, le=65535)
    metrics_path_prefix: str = ""
    metrics_standalone: bool = True
    live_metrics_interval_s: float = Field(default=1.0, gt=0)
    heartbeat_interval_s: float = Field(default=5.0, gt=0)
    shutdown_timeout_s: float = Field(default=10.0, gt=0)
    dlq_path: str | None = None

    @field_validator("metrics_path_prefix")
    @classmethod
    def _validate_metrics_path_prefix(cls, value: str) -> str:
        return normalize_metrics_path_prefix(value)

    @field_validator("subject_prefix")
    @classmethod
    def _validate_subject_prefix(cls, value: str) -> str:
        return validate_subject_prefix(value)

    @field_validator("log_level")
    @classmethod
    def _validate_log_level(cls, value: str) -> str:
        normalized = value.upper()
        if normalized not in _ALLOWED_LOG_LEVELS:
            raise ValueError(
                f"invalid LOG_LEVEL {value!r}: expected one of {sorted(_ALLOWED_LOG_LEVELS)}"
            )
        return normalized

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> ServiceConfig:
        """Build configuration from environment variables.

        Raises ValueError with a clear message when SERVICE_NAME is missing.
        """
        source = os.environ if env is None else env
        service_name = source.get("SERVICE_NAME")
        if not service_name:
            raise ValueError("SERVICE_NAME environment variable is required")

        port = _parse_int(source, "METRICS_PORT")
        live_metrics_interval = _parse_float(source, "LIVE_METRICS_INTERVAL_S")
        metrics_standalone = _parse_bool(source, "METRICS_STANDALONE")
        heartbeat = _parse_float(source, "HEARTBEAT_INTERVAL_S")
        shutdown = _parse_float(source, "SHUTDOWN_TIMEOUT_S")
        return cls(
            service_name=service_name,
            nats_url=source.get("NATS_URL") or "nats://127.0.0.1:4222",
            subject_prefix=source.get("BUS_SUBJECT_PREFIX") or DEFAULT_SUBJECT_PREFIX,
            log_level=source.get("LOG_LEVEL") or "INFO",
            metrics_host=source.get("METRICS_HOST") or "127.0.0.1",
            metrics_port=9100 if port is None else port,
            metrics_path_prefix=source.get("METRICS_PATH_PREFIX") or "",
            metrics_standalone=True if metrics_standalone is None else metrics_standalone,
            live_metrics_interval_s=(
                1.0 if live_metrics_interval is None else live_metrics_interval
            ),
            heartbeat_interval_s=5.0 if heartbeat is None else heartbeat,
            shutdown_timeout_s=10.0 if shutdown is None else shutdown,
            dlq_path=source.get("DLQ_PATH") or None,
        )


__all__ = ["ServiceConfig"]
