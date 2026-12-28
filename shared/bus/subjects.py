"""NATS subject naming rules for the service contract.

Every event is published on ``<BUS_SUBJECT_PREFIX>.events.<event_type>``.
``BUS_SUBJECT_PREFIX`` defaults to ``steve``.
"""

from __future__ import annotations

import re

from shared.events.envelope import EVENT_TYPE_RE

DEFAULT_SUBJECT_PREFIX = "steve"

_PREFIX_RE = re.compile(r"^[a-z0-9_-]+(?:\.[a-z0-9_-]+)*$")
_FILTER_TOKEN_RE = re.compile(r"^(?:[a-z0-9_-]+|\*|>)$")


def validate_subject_prefix(prefix: str) -> str:
    """Validate and return a subject prefix (no trailing dot)."""
    if not _PREFIX_RE.fullmatch(prefix):
        raise ValueError(
            f"invalid subject prefix {prefix!r}: expected lowercase dot-separated tokens"
        )
    return prefix


def event_subject(event_type: str, prefix: str = DEFAULT_SUBJECT_PREFIX) -> str:
    """Return the publish subject for a concrete event type."""
    validate_subject_prefix(prefix)
    if not EVENT_TYPE_RE.fullmatch(event_type):
        raise ValueError(f"invalid event type {event_type!r}")
    return f"{prefix}.events.{event_type}"


def event_filter(pattern: str = ">", prefix: str = DEFAULT_SUBJECT_PREFIX) -> str:
    """Return a subscribe subject filter for an event-type pattern.

    ``pattern`` may be an exact event type, a wildcard such as
    ``vision.>`` or a full ``>`` subscription to all events.
    """
    validate_subject_prefix(prefix)
    tokens = pattern.split(".")
    if not tokens or any(not _FILTER_TOKEN_RE.fullmatch(t) for t in tokens):
        raise ValueError(f"invalid event filter {pattern!r}")
    if ">" in tokens and tokens[-1] != ">":
        raise ValueError("the '>' wildcard must be the final token")
    if "*" in tokens[:-1] and ">" in tokens:
        raise ValueError("'*' cannot be combined with a trailing '>'")
    return f"{prefix}.events.{pattern}"


def heartbeat_subject(prefix: str = DEFAULT_SUBJECT_PREFIX) -> str:
    """Return the subject used for service heartbeats."""
    return event_subject("system.heartbeat", prefix)


__all__ = [
    "DEFAULT_SUBJECT_PREFIX",
    "validate_subject_prefix",
    "event_subject",
    "event_filter",
    "heartbeat_subject",
]
