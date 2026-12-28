"""Vision event payload models.

Provenance for these events is typically ``observed`` (measured by the
camera pipeline) or ``inferred`` (model-derived conclusions).
"""

from __future__ import annotations

from pydantic import BaseModel, ConfigDict, Field

from shared.events.registry import DEFAULT_REGISTRY

__all__ = ["PersonEntered", "PersonLeft"]


@DEFAULT_REGISTRY.register("vision.person_entered", "1.0.0")
class PersonEntered(BaseModel):
    """Payload for ``vision.person_entered``.

    Emitted when the vision service detects a new person entering a zone.
    """

    model_config = ConfigDict(extra="ignore")

    person_id: str | None = Field(
        default=None, description="Stable identifier, if recognition succeeded."
    )
    zone: str = Field(description="Zone the person entered, e.g. 'front_door'.")
    camera: str = Field(description="Camera id that observed the entry.")
    confidence: float = Field(ge=0.0, le=1.0, description="Detection confidence.")
    bbox: tuple[float, float, float, float] | None = Field(
        default=None, description="Bounding box (x, y, w, h) in normalized coords."
    )


@DEFAULT_REGISTRY.register("vision.person_left", "1.0.0")
class PersonLeft(BaseModel):
    """Payload for ``vision.person_left``.

    Emitted when a previously detected person leaves a zone (or exits the
    frame without a subsequent re-detection).
    """

    model_config = ConfigDict(extra="ignore")

    person_id: str | None = Field(
        default=None, description="Stable identifier, if recognition succeeded."
    )
    zone: str = Field(description="Zone the person left.")
    camera: str = Field(description="Camera id that observed the exit.")
    dwell_seconds: float | None = Field(
        default=None, ge=0.0, description="Time spent in zone, if known."
    )
