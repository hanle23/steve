"""Adapter pattern for wrapping non-Python binaries as services."""

from shared.adapter.binary import BinaryAdapterService
from shared.adapter.config import AdapterConfig

__all__ = ["BinaryAdapterService", "AdapterConfig"]
