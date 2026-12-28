"""Exceptions raised by event encode/decode validation."""

from __future__ import annotations


class EventSchemaError(ValueError):
    """Base class for all event validation errors."""


class UnknownEventError(EventSchemaError):
    """Raised when no payload model is registered for the event type."""


class UnsupportedVersionError(EventSchemaError):
    """Raised when the event type exists but its major version is unknown.

    A major bump means the schema changed in a breaking way, so old
    consumers must not try to interpret the payload.
    """


class PayloadValidationError(EventSchemaError):
    """Raised when a payload does not match its registered model."""


class EnvelopeValidationError(EventSchemaError):
    """Raised when an incoming dict is not a valid event envelope.

    Wraps the underlying pydantic ``ValidationError`` so callers can catch
    one type at the boundary; the original error is available as ``cause``.
    """

    def __init__(self, message: str, cause: Exception | None = None) -> None:
        super().__init__(message)
        self.cause = cause
