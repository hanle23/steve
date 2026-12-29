"""System/meta event payload models."""

from __future__ import annotations

from pydantic import BaseModel, ConfigDict, Field

from shared.events.registry import DEFAULT_REGISTRY

__all__ = ["SystemHeartbeat"]


@DEFAULT_REGISTRY.register("system.heartbeat", "1.0.0")
class SystemHeartbeat(BaseModel):
    """Payload for ``system.heartbeat`` — periodic liveness signal.

    Provenance is ``observed`` (the service measured its own state).
    """

    model_config = ConfigDict(extra="ignore")

    service: str = Field(description="Name of the service emitting the heartbeat.")
    status: str = Field(default="ok", description="Free-form status, e.g. 'ok', 'degraded'.")
    uptime_seconds: float | None = Field(
        default=None, ge=0.0, description="Process uptime, if tracked."
    )
