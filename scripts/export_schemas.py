#!/usr/bin/env python3
"""Export the event schemas (envelope + registered payload types) to JSON.

The pydantic models in ``shared/events/`` are the single source of truth
(Linear T-24); this script renders them as JSON Schema into ``schemas/``:

- ``schemas/events.schemas.json``        — the current export
- ``schemas/events.schemas.baseline.json`` — compatibility baseline
  (written with ``--write-baseline``; compared against by
  ``scripts/check_compat.py`` in CI)

Usage (from the repo root)::

    python scripts/export_schemas.py
    python scripts/export_schemas.py --write-baseline
    python scripts/export_schemas.py --check   # CI: fail if export is stale
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from shared.events import (  # noqa: E402
    DEFAULT_REGISTRY,
    SCHEMA_VERSION,
    Envelope,
    major_of,
)

DEFAULT_OUTPUT = REPO_ROOT / "schemas" / "events.schemas.json"
DEFAULT_BASELINE = REPO_ROOT / "schemas" / "events.schemas.baseline.json"


def build_document(registry=DEFAULT_REGISTRY) -> dict[str, Any]:
    """Build the consolidated JSON Schema document for the registry."""
    events: dict[str, list[dict[str, Any]]] = {}
    for event_type, version, model in registry.items():
        events.setdefault(event_type, []).append(
            {
                "major": major_of(version),
                "version": version,
                "model": model.__name__,
                "payload": model.model_json_schema(),
            }
        )
    return {
        "generator": "scripts/export_schemas.py",
        "envelope_version": SCHEMA_VERSION,
        "envelope": Envelope.model_json_schema(),
        "events": {t: events[t] for t in sorted(events)},
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--output",
        type=Path,
        default=DEFAULT_OUTPUT,
        help="where to write the current schema export (default: %(default)s)",
    )
    parser.add_argument(
        "--baseline",
        type=Path,
        default=DEFAULT_BASELINE,
        help="baseline file written with --write-baseline (default: %(default)s)",
    )
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument(
        "--write-baseline",
        action="store_true",
        help="also write the baseline file (run after intentional schema changes)",
    )
    mode.add_argument(
        "--check",
        action="store_true",
        help="verify the checked-in export matches the models without writing; "
        "exit 1 if it is stale",
    )
    args = parser.parse_args(argv)

    doc = build_document()
    text = json.dumps(doc, indent=2) + "\n"

    if args.check:
        try:
            existing = args.output.read_text(encoding="utf-8")
        except OSError as e:
            print(
                f"error: could not read schema export {args.output}: {e}\n"
                "run: python scripts/export_schemas.py",
                file=sys.stderr,
            )
            return 1
        if existing != text:
            print(
                f"error: schema export is stale: {args.output}\n"
                "run: python scripts/export_schemas.py",
                file=sys.stderr,
            )
            return 1
        print(f"OK: {args.output} is up to date")
        return 0

    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(text, encoding="utf-8")
    n_events = sum(len(v) for v in doc["events"].values())
    print(f"wrote {args.output} ({len(doc['events'])} event types, {n_events} versions)")

    if args.write_baseline:
        args.baseline.parent.mkdir(parents=True, exist_ok=True)
        args.baseline.write_text(text, encoding="utf-8")
        print(f"wrote {args.baseline} (baseline)")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
