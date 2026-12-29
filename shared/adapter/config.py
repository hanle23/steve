"""Configuration for the binary adapter wrapper."""

from __future__ import annotations

import json
import os
import shlex
from collections.abc import Mapping

from pydantic import BaseModel, ConfigDict, Field, field_validator

from shared.events import Provenance
from shared.events.envelope import EVENT_TYPE_RE


def _parse_float(source: Mapping[str, str], name: str) -> float | None:
    raw = source.get(name)
    if raw is None or raw == "":
        return None
    try:
        return float(raw)
    except ValueError as exc:
        raise ValueError(f"invalid {name}={raw!r}: {exc}") from exc


class AdapterConfig(BaseModel):
    """Settings for wrapping a non-Python binary as a contract-compliant service."""

    model_config = ConfigDict(frozen=True)

    command: list[str] = Field(min_length=1)
    event_type: str
    provenance: Provenance = Provenance.observed
    restart_backoff_s: float = Field(default=1.0, gt=0)
    max_restart_backoff_s: float = Field(default=30.0, gt=0)
    stop_timeout_s: float | None = Field(default=None, gt=0)

    @field_validator("event_type")
    @classmethod
    def _validate_event_type(cls, value: str) -> str:
        if not EVENT_TYPE_RE.fullmatch(value):
            raise ValueError(f"invalid event type {value!r}")
        return value

    @staticmethod
    def _parse_command(raw: str) -> list[str]:
        stripped = raw.strip()
        if not stripped:
            raise ValueError("ADAPTER_COMMAND is empty")
        if stripped.startswith("["):
            parsed = json.loads(stripped)
            if (
                not isinstance(parsed, list)
                or not parsed
                or not all(isinstance(part, str) for part in parsed)
            ):
                raise ValueError("ADAPTER_COMMAND JSON must be a non-empty list of strings")
            return parsed
        return shlex.split(stripped)

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> AdapterConfig:
        source = os.environ if env is None else env
        raw_command = source.get("ADAPTER_COMMAND")
        if not raw_command:
            raise ValueError("ADAPTER_COMMAND environment variable is required")
        event_type = source.get("ADAPTER_EVENT_TYPE")
        if not event_type:
            raise ValueError("ADAPTER_EVENT_TYPE environment variable is required")

        raw_provenance = source.get("ADAPTER_PROVENANCE")
        provenance = Provenance(raw_provenance.lower()) if raw_provenance else Provenance.observed
        backoff = _parse_float(source, "ADAPTER_RESTART_BACKOFF_S")
        max_backoff = _parse_float(source, "ADAPTER_MAX_RESTART_BACKOFF_S")
        stop_timeout = _parse_float(source, "ADAPTER_STOP_TIMEOUT_S")
        return cls(
            command=cls._parse_command(raw_command),
            event_type=event_type,
            provenance=provenance,
            restart_backoff_s=1.0 if backoff is None else backoff,
            max_restart_backoff_s=30.0 if max_backoff is None else max_backoff,
            stop_timeout_s=stop_timeout,
        )


__all__ = ["AdapterConfig"]
