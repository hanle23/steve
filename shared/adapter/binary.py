"""Sidecar adapter that turns a line-producing binary into a service."""

from __future__ import annotations

import asyncio
import json
import os
from typing import Any

from pydantic import BaseModel, ValidationError

from shared.adapter.config import AdapterConfig
from shared.events import DEFAULT_REGISTRY
from shared.service.config import ServiceConfig
from shared.service.runtime import ServiceRuntime


class BinaryAdapterService(ServiceRuntime):
    """Wraps a non-Python binary and exposes it through the service contract.

    The child binary writes one JSON object per stdout line. Each line is
    validated against the configured event payload model and published on
    the bus. The adapter owns heartbeats, metrics, structured logs, and
    graceful shutdown, and restarts the child if it exits unexpectedly.

    For binaries with a different output protocol, subclass and override
    :meth:`parse_line` to translate one stdout line into a registered
    payload model.
    """

    def __init__(
        self,
        service_config: ServiceConfig,
        adapter_config: AdapterConfig | None = None,
    ) -> None:
        super().__init__(service_config)
        self.adapter_config = adapter_config or AdapterConfig.from_env()
        self._child: asyncio.subprocess.Process | None = None
        self._stopping = False
        self._payload_model: type[BaseModel] | None = None
        self._payload_version: str | None = None

    async def setup(self) -> None:
        event_type = self.adapter_config.event_type
        version = DEFAULT_REGISTRY.registered_version(event_type)
        if version is None:
            raise ValueError(f"no event schema registered for {event_type!r}")
        self._payload_version = version
        self._payload_model = DEFAULT_REGISTRY.lookup(event_type, version)
        self.spawn(self._supervise_child(), name="adapter-child-supervisor")

    def parse_line(self, line: str) -> BaseModel:
        """Translate one stdout line into a validated payload model."""
        if self._payload_model is None:
            raise RuntimeError("adapter is not started")
        data: Any = json.loads(line)
        if not isinstance(data, dict):
            raise ValueError("adapter output line must be a JSON object")
        return self._payload_model.model_validate(data)

    async def _handle_line(self, line: str) -> None:
        text = line.strip()
        if not text:
            return
        try:
            with self.timing.stage(
                "adapter.parse",
                event_type=self.adapter_config.event_type,
            ):
                payload = self.parse_line(text)
            await self.publish(payload, provenance=self.adapter_config.provenance)
        except (json.JSONDecodeError, ValidationError, ValueError, TypeError) as exc:
            self.record_invalid(
                text,
                exc,
                event_type=self.adapter_config.event_type,
                version=self._payload_version,
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self.logger.error(
                "failed to publish adapter output",
                extra={"fields": {"error": str(exc)}},
            )

    async def _log_stderr(self, stream: asyncio.StreamReader) -> None:
        while True:
            raw = await stream.readline()
            if not raw:
                return
            text = raw.decode("utf-8", errors="replace").strip()
            if text:
                self.logger.warning(
                    "adapter child stderr",
                    extra={"fields": {"child_output": text}},
                )

    async def _supervise_child(self) -> None:
        cfg = self.adapter_config
        backoff = cfg.restart_backoff_s
        while not self._stopping and not self.shutdown_requested:
            try:
                proc = await asyncio.create_subprocess_exec(
                    *cfg.command,
                    stdin=asyncio.subprocess.DEVNULL,
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.PIPE,
                    env=os.environ.copy(),
                )
            except Exception as exc:
                self.logger.error(
                    "failed to start adapter child",
                    extra={"fields": {"command": cfg.command, "error": str(exc)}},
                )
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, cfg.max_restart_backoff_s)
                continue

            self._child = proc
            backoff = cfg.restart_backoff_s
            self.logger.info(
                "adapter child started",
                extra={"fields": {"pid": proc.pid, "command": cfg.command}},
            )
            assert proc.stderr is not None
            stderr_task = asyncio.create_task(self._log_stderr(proc.stderr))
            returncode: int | None = None
            try:
                assert proc.stdout is not None
                while True:
                    raw = await proc.stdout.readline()
                    if not raw:
                        break
                    await self._handle_line(raw.decode("utf-8", errors="replace"))
                returncode = await proc.wait()
            except asyncio.CancelledError:
                raise
            finally:
                stderr_task.cancel()
                await asyncio.gather(stderr_task, return_exceptions=True)
                if self._child is proc:
                    self._child = None

            if self._stopping or self.shutdown_requested:
                break
            self.logger.warning(
                "adapter child exited unexpectedly; restarting",
                extra={"fields": {"returncode": returncode, "backoff_s": backoff}},
            )
            self.metrics.record_child_restart()
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, cfg.max_restart_backoff_s)

    async def on_shutdown(self) -> None:
        self._stopping = True
        proc = self._child
        if proc is None or proc.returncode is not None:
            return
        remaining = self.config.shutdown_timeout_s
        timeout = (
            self.adapter_config.stop_timeout_s
            if self.adapter_config.stop_timeout_s is not None
            else max(0.1, min(5.0, remaining / 2))
        )
        self.logger.info(
            "stopping adapter child",
            extra={"fields": {"pid": proc.pid, "timeout_s": timeout}},
        )
        try:
            proc.terminate()
        except ProcessLookupError:
            return
        try:
            await asyncio.wait_for(proc.wait(), timeout=timeout)
        except TimeoutError:
            self.logger.warning("adapter child did not exit; killing it")
            try:
                proc.kill()
            except ProcessLookupError:
                return
            await proc.wait()


__all__ = ["BinaryAdapterService"]
