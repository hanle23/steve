"""Run the example wrapped-binary service: ``python -m services.example_binary``."""

from __future__ import annotations

import asyncio

from services.example_binary.service import ExampleBinaryService
from shared.adapter import AdapterConfig
from shared.service import ServiceConfig


async def main() -> None:
    service = ExampleBinaryService(ServiceConfig.from_env(), AdapterConfig.from_env())
    await service.run()


if __name__ == "__main__":
    asyncio.run(main())
