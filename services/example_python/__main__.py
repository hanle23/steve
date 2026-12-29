"""Run the example Python service: ``python -m services.example_python``."""

from __future__ import annotations

import asyncio

from services.example_python.service import ExamplePythonService
from shared.service import ServiceConfig


async def main() -> None:
    await ExamplePythonService(ServiceConfig.from_env()).run()


if __name__ == "__main__":
    asyncio.run(main())
