"""Built-in payload types.

Importing this package registers all built-in event types into
:data:`shared.events.DEFAULT_REGISTRY`::

    from shared.events import DEFAULT_REGISTRY
    import shared.events.types  # noqa: F401  (registers built-ins)
"""

from shared.events.types import system, vision

__all__ = ["system", "vision"]
