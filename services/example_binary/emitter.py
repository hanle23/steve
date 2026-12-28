#!/usr/bin/env python3
"""Standalone fake sensor binary: emits JSON lines describing person entries."""

from __future__ import annotations

import json
import os
import signal
import time


def _stop(signum: int, frame: object) -> None:
    raise SystemExit(0)


def main() -> None:
    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)
    interval = float(os.environ.get("EMITTER_INTERVAL_S", "1.0"))
    zone = os.environ.get("EMITTER_ZONE", "front_door")
    count = 0
    while True:
        count += 1
        payload = {
            "person_id": f"demo-person-{(count % 3) + 1}",
            "zone": zone,
            "camera": "demo-camera",
            "confidence": 0.9,
        }
        print(json.dumps(payload), flush=True)
        time.sleep(interval)


if __name__ == "__main__":
    main()
