"""Example non-Python-style producer wrapped by the generic binary adapter."""

from __future__ import annotations

from shared.adapter import AdapterConfig, BinaryAdapterService
from shared.service import ServiceConfig


class ExampleBinaryService(BinaryAdapterService):
    """Dummy wrapped binary using the shared adapter implementation."""

    def __init__(
        self,
        service_config: ServiceConfig,
        adapter_config: AdapterConfig | None = None,
    ) -> None:
        super().__init__(service_config, adapter_config)


__all__ = ["ExampleBinaryService"]
