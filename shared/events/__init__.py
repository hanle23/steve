"""Shared events package — versioned event envelope and payload registry.

Single source of truth for the event schema (Linear T-24). Import from
here at service boundaries::

    from shared.events import DEFAULT_REGISTRY, Envelope, decode, encode
"""

from shared.events import types as _types  # noqa: F401  (registers built-in payload types)
from shared.events.envelope import (
    SCHEMA_VERSION,
    Envelope,
    Provenance,
    major_of,
    make_envelope,
    parse_semver,
)
from shared.events.errors import (
    EnvelopeValidationError,
    EventSchemaError,
    PayloadValidationError,
    UnknownEventError,
    UnsupportedVersionError,
)
from shared.events.registry import DEFAULT_REGISTRY, EventRegistry, decode, encode

__all__ = [
    "SCHEMA_VERSION",
    "Envelope",
    "Provenance",
    "make_envelope",
    "major_of",
    "parse_semver",
    "EnvelopeValidationError",
    "EventSchemaError",
    "PayloadValidationError",
    "UnknownEventError",
    "UnsupportedVersionError",
    "DEFAULT_REGISTRY",
    "EventRegistry",
    "decode",
    "encode",
]
