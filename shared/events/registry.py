"""Event registry — maps ``(event_type, major_version)`` to payload models.

Registration is done with a decorator::

    @DEFAULT_REGISTRY.register("vision.person_entered", "1.0.0")
    class PersonEntered(BaseModel):
        ...

The registry is keyed by ``(event_type, major)``: consumers accept any
minor/patch version within the registered major. A different major means
the payload contract changed and the message must be dead-lettered.

Encoding/decoding:

- :func:`encode` builds an :class:`~shared.events.envelope.Envelope` from
  a registered payload *instance* (version comes from the registration)
  and returns the JSON-safe wire form (``model_dump(mode="json")``).
- :func:`decode` parses raw bytes/str, validates the envelope, checks the
  version, validates the payload, and returns ``(Envelope, instance)``.

Validation happens here — at the service boundary — not inside models.
"""

from __future__ import annotations

import json
from typing import Any, Callable, TypeVar

from pydantic import BaseModel, ValidationError

from shared.events.envelope import (
    EVENT_TYPE_RE,
    Envelope,
    major_of,
    parse_semver,
)
from shared.events.errors import (
    EnvelopeValidationError,
    EventSchemaError,
    PayloadValidationError,
    UnknownEventError,
    UnsupportedVersionError,
)

T = TypeVar("T", bound=BaseModel)


class EventRegistry:
    """Registry of event payload models keyed by ``(event_type, major)``."""

    def __init__(self) -> None:
        self._by_key: dict[tuple[str, int], tuple[str, type[BaseModel]]] = {}
        self._by_model: dict[type[BaseModel], tuple[str, str]] = {}

    # -- registration ----------------------------------------------------

    def register(self, event_type: str, version: str) -> Callable[[type[T]], type[T]]:
        """Decorator: register ``event_type`` at semver ``version``.

        >>> @registry.register("vision.person_entered", "1.0.0")
        ... class PersonEntered(BaseModel): ...

        The event type must be a lowercase dotted name (validated eagerly
        so mistakes surface at import time, not at first send).
        """
        if not EVENT_TYPE_RE.fullmatch(event_type):
            raise ValueError(
                f"invalid event type {event_type!r}: expected a lowercase "
                "dotted name (no spaces or wildcards)"
            )
        major = parse_semver(version)[0]  # raises ValueError on bad semver

        def decorator(cls: type[T]) -> type[T]:
            if not issubclass(cls, BaseModel):
                raise TypeError(f"{cls!r} is not a pydantic BaseModel")
            if cls in self._by_model:
                raise ValueError(f"{cls.__name__} is already registered")
            key = (event_type, major)
            if key in self._by_key:
                raise ValueError(
                    f"{event_type} v{major} is already registered "
                    f"({self._by_key[key][1].__name__})"
                )
            self._by_key[key] = (version, cls)
            self._by_model[cls] = (event_type, version)
            return cls

        return decorator

    def lookup(self, event_type: str, version: str) -> type[BaseModel]:
        """Return the payload model for ``event_type`` at ``version``.

        Any minor/patch version within the registered major matches.

        :raises UnknownEventError: no model registered for ``event_type``.
        :raises UnsupportedVersionError: a different major is registered.
        """
        major = major_of(version)
        entry = self._by_key.get((event_type, major))
        if entry is None:
            known = self.versions_for(event_type)
            if not known:
                raise UnknownEventError(event_type)
            raise UnsupportedVersionError(event_type, version, known)
        return entry[1]

    def registered_version(self, event_type: str) -> str | None:
        """The registered semver for ``event_type`` (first major wins)."""
        for (et, _major), (version, _cls) in self._by_key.items():
            if et == event_type:
                return version
        return None

    def version_for_model(self, model: type[BaseModel]) -> str | None:
        """The registered version for a model class (reverse lookup)."""
        entry = self._by_model.get(model)
        return entry[1] if entry else None

    def event_type_for_model(self, model: type[BaseModel]) -> str | None:
        """The registered event type for a model class (reverse lookup)."""
        entry = self._by_model.get(model)
        return entry[0] if entry else None

    # -- introspection ----------------------------------------------------

    def known_types(self) -> set[str]:
        return {et for (et, _major) in self._by_key}

    def versions_for(self, event_type: str) -> list[str]:
        return sorted(
            version
            for (et, _major), (version, _cls) in self._by_key.items()
            if et == event_type
        )

    def is_registered(self, model: type[BaseModel]) -> bool:
        return model in self._by_model

    def items(self) -> list[tuple[str, str, type[BaseModel]]]:
        """All registrations as ``(event_type, version, model)``."""
        return [
            (event_type, version, cls)
            for (event_type, _major), (version, cls) in sorted(self._by_key.items())
        ]

    def __len__(self) -> int:
        return len(self._by_key)

    def __contains__(self, key: tuple[str, int]) -> bool:
        return key in self._by_key


#: Process-wide registry. Built-in types register themselves on import
#: (see ``shared.events.types``).
DEFAULT_REGISTRY = EventRegistry()


# -- encode / decode ------------------------------------------------------


def encode(
    registry: EventRegistry,
    payload: BaseModel,
    source: str,
    *,
    correlation_id: str | None = None,
    confidence: float | None = None,
    provenance: Any = None,
) -> dict[str, Any]:
    """Build an envelope around a registered payload instance and return
    the JSON-safe wire form (``model_dump(mode="json")``).

    The version is taken from the model's registration; ``id``/``ts_ns``
    are generated. ``provenance`` may be a :class:`Provenance` or its
    string value.

    :raises UnknownEventError: the model class is not registered.
    """
    from shared.events.envelope import make_envelope  # local: avoid import cycle

    model = type(payload)
    event_type = registry.event_type_for_model(model)
    version = registry.version_for_model(model)
    if event_type is None or version is None:
        raise UnknownEventError(
            f"{model.__name__} is not registered in this registry"
        )

    envelope = make_envelope(
        event_type,
        source,
        version,
        payload.model_dump(mode="json"),
        correlation_id=correlation_id,
        confidence=confidence,
        provenance=provenance,
    )
    return envelope.model_dump(mode="json")


def decode(
    registry: EventRegistry, raw: bytes | str
) -> tuple[Envelope, BaseModel]:
    """Parse, validate, and return ``(Envelope, payload_instance)``.

    Validation order: envelope shape → known type → major version →
    payload schema. Failures raise subclasses of
    :class:`~shared.events.errors.EventSchemaError` so callers can
    dead-letter them.

    Unknown fields in the envelope or payload are ignored.
    """
    if isinstance(raw, bytes):
        try:
            raw = raw.decode("utf-8")
        except UnicodeDecodeError as e:
            raise EventSchemaError(f"message is not valid UTF-8: {e}") from e

    try:
        data = json.loads(raw)
    except json.JSONDecodeError as e:
        raise EventSchemaError(f"message is not valid JSON: {e}") from e

    if not isinstance(data, dict):
        raise EventSchemaError(f"message must be a JSON object, got {type(data).__name__}")

    try:
        envelope = Envelope.model_validate(data)
    except ValidationError as e:
        raise EnvelopeValidationError(
            f"invalid event envelope: {e.error_count()} error(s)", e
        ) from e

    event_type = envelope.type
    version = envelope.v

    model = registry.lookup(event_type, version)  # raises UnknownEventError / UnsupportedVersionError

    try:
        instance = model.model_validate(envelope.payload)
    except ValidationError as e:
        raise PayloadValidationError(
            f"payload for {event_type} v{version} failed validation: "
            f"{e.error_count()} error(s)"
        ) from e

    return envelope, instance


# Register built-in types so `import shared.events` is enough.
def _register_builtins() -> None:
    import shared.events.types  # noqa: F401  (registers into DEFAULT_REGISTRY)


_register_builtins()
