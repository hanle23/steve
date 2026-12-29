"""Starter Python service implementing the service contract through shared code."""

from __future__ import annotations

from pydantic import BaseModel

from shared.events import Envelope
from shared.service import ServiceRuntime


class ExamplePythonService(ServiceRuntime):
    """Example service that subscribes to an event and tolerates bad input.

    Copy this folder as the starting point for a new Python service and
    replace the subscription and handler with the service's real work.
    """

    async def setup(self) -> None:
        await self.subscribe("vision.person_entered", self.handle_person_entered)

    async def handle_person_entered(self, envelope: Envelope, payload: BaseModel) -> None:
        zone = getattr(payload, "zone", None)
        self.logger.info(
            "person entered event received",
            extra={
                "fields": {
                    "event_id": envelope.id,
                    "correlation_id": envelope.correlation_id,
                    "source": envelope.source,
                    "zone": zone,
                }
            },
        )


__all__ = ["ExamplePythonService"]
