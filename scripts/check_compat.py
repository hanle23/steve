#!/usr/bin/env python3
"""CI compatibility gate for the event schema (Linear T-24).

Compares the current models (built in memory from the pydantic source of
truth, or from ``--current`` if given) against the committed baseline
(``schemas/events.schemas.baseline.json``) and exits non-zero if any
BREAKING change is detected:

- an event type present in the baseline but missing in current
- an event-type major present in the baseline but missing in current
- a field removed from a payload model
- a field's type changed
- a new REQUIRED field added (required set grew)
- an enum narrowed (values removed)

Allowed without a major bump:

- adding OPTIONAL fields
- widening enums (new values added)
- doc/description/example churn, default changes, field renames order

Envelope changes are breaking unless the envelope version major was
bumped (envelope_version major > baseline major).

Usage (from repo root)::

    python scripts/check_compat.py            # gate: exit 1 on break
    python scripts/check_compat.py --baseline path/to/other.json
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

_REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(_REPO_ROOT))

from scripts.export_schemas import DEFAULT_BASELINE, build_document  # noqa: E402

# JSON Schema keys that may change freely without breaking consumers.
_VOLATILE_KEYS = {"description", "title", "examples", "default", "deprecated"}

EXIT_COMPATIBLE = 0
EXIT_BREAKING = 1
EXIT_USAGE = 2


def _strip_volatile(node: Any) -> Any:
    """Recursively remove volatile keys so diffs focus on structure."""
    if isinstance(node, dict):
        return {
            k: _strip_volatile(v)
            for k, v in node.items()
            if k not in _VOLATILE_KEYS
        }
    if isinstance(node, list):
        return [_strip_volatile(v) for v in node]
    return node


def _fields(model: dict) -> dict[str, dict]:
    """Return {field_name: {required: bool, schema: stripped schema}}."""
    props = model.get("properties", {})
    required = set(model.get("required", []))
    return {
        name: {
            "required": name in required,
            "schema": _strip_volatile(spec),
        }
        for name, spec in props.items()
    }


def _enums(model: dict) -> dict[str, set]:
    """Map property name -> enum value set (from $ref-free inline enums)."""
    out: dict[str, set] = {}
    for name, spec in model.get("properties", {}).items():
        values = spec.get("enum")
        if values is not None:
            out[name] = set(values)
    return out


def _compare_envelope(baseline: dict, current: dict) -> list[str]:
    problems: list[str] = []
    b_major = int(baseline["envelope_version"].split(".")[0])
    c_major = int(current["envelope_version"].split(".")[0])

    if c_major != b_major:
        # Envelope major bump: any envelope change is permitted.
        return problems

    b_fields = _fields(baseline["envelope"])
    c_fields = _fields(current["envelope"])

    for name in b_fields:
        if name not in c_fields:
            problems.append(f"envelope field removed: {name}")
    for name, b in b_fields.items():
        if name not in c_fields:
            continue
        c = c_fields[name]
        if b["schema"].get("type") != c["schema"].get("type"):
            problems.append(f"envelope field type changed: {name}")
        if not b["required"] and c["required"]:
            problems.append(f"envelope field made required: {name}")
    for name in c_fields:
        if name not in b_fields and c_fields[name]["required"]:
            problems.append(f"envelope required field added: {name}")

    b_enums = _enums(baseline["envelope"])
    c_enums = _enums(current["envelope"])
    for name, values in b_enums.items():
        if name in c_enums:
            removed = values - c_enums[name]
            if removed:
                problems.append(
                    f"envelope enum narrowed: {name} lost {sorted(removed)}"
                )
    return problems


def _compare_models(label: str, b_model: dict, c_model: dict) -> list[str]:
    problems: list[str] = []
    b_fields = _fields(b_model)
    c_fields = _fields(c_model)

    for name in b_fields:
        if name not in c_fields:
            problems.append(f"{label}: field removed: {name}")
    for name, b in b_fields.items():
        if name not in c_fields:
            continue
        c = c_fields[name]
        b_type = b["schema"].get("type")
        c_type = c["schema"].get("type")
        if b_type != c_type:
            problems.append(f"{label}: field type changed: {name}")
        if not b["required"] and c["required"]:
            problems.append(f"{label}: field made required: {name}")
    for name in c_fields:
        if name not in b_fields and c_fields[name]["required"]:
            problems.append(f"{label}: required field added: {name}")

    b_enums = _enums(b_model)
    c_enums = _enums(c_model)
    for name, values in b_enums.items():
        if name in c_enums:
            removed = values - c_enums[name]
            if removed:
                problems.append(
                    f"{label}: enum narrowed: {name} lost {sorted(removed)}"
                )

    return problems


def diff(baseline: dict, current: dict) -> list[str]:
    """Return a list of human-readable breaking-change descriptions."""
    problems: list[str] = []

    problems.extend(_compare_envelope(baseline, current))

    b_events = baseline.get("events", {})
    c_events = current.get("events", {})

    for event_type, b_versions in b_events.items():
        if event_type not in c_events:
            problems.append(f"{event_type}: event type removed entirely")
            continue
        c_versions = {entry["major"]: entry for entry in c_events[event_type]}
        for entry in b_versions:
            major = entry["major"]
            if major not in c_versions:
                problems.append(f"{event_type} v{major}: major version removed")
                continue
            problems.extend(
                _compare_models(
                    f"{event_type} v{major}",
                    entry["payload"],
                    c_versions[major]["payload"],
                )
            )

    # New majors added for existing types are fine (that is how a
    # breaking payload change is supposed to ship); a NEW event type is
    # also fine — consumers ignore unknown types.
    return problems


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--baseline",
        type=Path,
        default=DEFAULT_BASELINE,
        help=f"Baseline export to compare against (default: {DEFAULT_BASELINE})",
    )
    parser.add_argument(
        "--current",
        type=Path,
        default=None,
        help="Compare against this exported document instead of building the "
        "current schema from the models in memory",
    )
    args = parser.parse_args(argv)

    if not args.baseline.exists():
        print(
            f"error: baseline not found: {args.baseline} "
            "(run: python scripts/export_schemas.py --write-baseline)",
            file=sys.stderr,
        )
        return EXIT_USAGE

    with open(args.baseline, encoding="utf-8") as f:
        baseline = json.load(f)

    if args.current is None:
        # Always build from the models so a stale checked-in export cannot
        # hide a breaking change.
        current = build_document()
    elif args.current.exists():
        with open(args.current, encoding="utf-8") as f:
            current = json.load(f)
    else:
        print(f"error: current export not found: {args.current}", file=sys.stderr)
        return EXIT_USAGE

    problems = diff(baseline, current)

    if problems:
        print(f"BREAKING schema changes detected ({len(problems)}):")
        for p in problems:
            print(f"  - {p}")
        print(
            "\nFix: bump the version major for the changed event type "
            "and register the new major, or keep the change backward "
            "compatible (add optional fields only). If the break was "
            "intentional and reviewed, regenerate both schema files with: "
            "python scripts/export_schemas.py --write-baseline"
        )
        return EXIT_BREAKING

    print("OK: no breaking changes vs baseline.")
    return EXIT_COMPATIBLE


if __name__ == "__main__":
    raise SystemExit(main())
