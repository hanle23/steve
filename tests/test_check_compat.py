"""Tests for the CI schema-compatibility gate (scripts/check_compat.py)."""

from __future__ import annotations

import io
import json
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest import mock

from scripts import check_compat
from scripts.export_schemas import build_document


def _copy() -> dict:
    return json.loads(json.dumps(build_document()))


def _first_payload(doc: dict) -> dict:
    """Return the payload model of the first registered event version."""
    event_type = next(iter(doc["events"]))
    return doc["events"][event_type][0]["payload"]


class TestStripVolatile(unittest.TestCase):
    def test_removes_volatile_keys_recursively(self) -> None:
        node = {
            "type": "object",
            "description": "old",
            "title": "Old",
            "properties": {
                "a": {"type": "string", "examples": ["x"], "default": "x"},
                "b": {"type": "integer", "deprecated": True},
            },
        }
        stripped = check_compat._strip_volatile(node)
        self.assertEqual(stripped["type"], "object")
        self.assertNotIn("description", stripped)
        self.assertNotIn("title", stripped)
        self.assertEqual(stripped["properties"]["a"], {"type": "string"})
        self.assertEqual(stripped["properties"]["b"], {"type": "integer"})

    def test_non_containers_pass_through(self) -> None:
        self.assertEqual(check_compat._strip_volatile(42), 42)
        self.assertEqual(check_compat._strip_volatile("x"), "x")


class TestFieldsAndEnums(unittest.TestCase):
    def test_fields_splits_required_and_props(self) -> None:
        model = {
            "properties": {"a": {"type": "string"}, "b": {"type": "number"}},
            "required": ["a"],
        }
        fields = check_compat._fields(model)
        self.assertEqual(set(fields), {"a", "b"})
        self.assertTrue(fields["a"]["required"])
        self.assertFalse(fields["b"]["required"])

    def test_enums_collects_inline_enums_only(self) -> None:
        model = {
            "properties": {
                "kind": {"type": "string", "enum": ["a", "b"]},
                "ref": {"anyOf": [{"type": "string"}]},
            }
        }
        enums = check_compat._enums(model)
        self.assertEqual(enums, {"kind": {"a", "b"}})


class TestDiffCompatible(unittest.TestCase):
    def test_identical_documents(self) -> None:
        doc = build_document()
        self.assertEqual(check_compat.diff(doc, _copy()), [])

    def test_added_optional_field(self) -> None:
        base = _copy()
        cur = _copy()
        base_payload = _first_payload(base)
        cur_payload = _first_payload(cur)
        base_payload.setdefault("properties", {})["extra_opt"] = {"type": "string"}
        cur_payload.setdefault("properties", {})["extra_opt"] = {"type": "string"}
        self.assertEqual(check_compat.diff(base, cur), [])

    def test_volatile_key_changes_ignored(self) -> None:
        base = _copy()
        cur = _copy()
        b_props = _first_payload(base).get("properties", {})
        c_props = _first_payload(cur).get("properties", {})
        if not b_props:
            self.skipTest("baseline payload has no properties")
        name = next(iter(b_props))
        b_props[name]["description"] = "new description"
        b_props[name]["examples"] = ["demo"]
        c_props[name]["title"] = "Different Title"
        self.assertEqual(check_compat.diff(base, cur), [])

    def test_enum_widening_allowed(self) -> None:
        base = _copy()
        cur = _copy()
        for doc, values in ((base, ["a", "b", "c"]), (cur, ["a", "b", "c", "d"])):
            payload = _first_payload(doc)
            payload.setdefault("properties", {})["mode"] = {
                "type": "string",
                "enum": values,
            }
        self.assertEqual(check_compat.diff(base, cur), [])

    def test_new_event_type_allowed(self) -> None:
        base = _copy()
        cur = _copy()
        cur["events"]["brand.new_thing"] = [
            {
                "major": 1,
                "version": "1.0.0",
                "model": {"type": "object", "properties": {}, "required": []},
                "payload": {"type": "object", "properties": {}, "required": []},
            }
        ]
        self.assertEqual(check_compat.diff(base, cur), [])

    def test_new_major_for_existing_type_allowed(self) -> None:
        base = _copy()
        cur = _copy()
        event_type = next(iter(cur["events"]))
        cur["events"][event_type].append(
            {
                "major": 99,
                "version": "99.0.0",
                "model": {"type": "object", "properties": {}, "required": []},
                "payload": {"type": "object", "properties": {}, "required": []},
            }
        )
        self.assertEqual(check_compat.diff(base, cur), [])


class TestDiffBreaking(unittest.TestCase):
    def test_removed_field(self) -> None:
        base = _copy()
        cur = _copy()
        c_props = _first_payload(cur).get("properties", {})
        if not c_props:
            self.skipTest("payload has no properties")
        name = next(iter(c_props))
        c_model = _first_payload(cur)
        del c_props[name]
        c_model["required"] = [r for r in c_model.get("required", []) if r != name]
        problems = check_compat.diff(base, cur)
        self.assertTrue(
            any(f"field removed: {name}" in p for p in problems), problems
        )

    def test_changed_field_type(self) -> None:
        base = _copy()
        cur = _copy()
        for doc, new_type in ((base, "string"), (cur, "integer")):
            props = _first_payload(doc).get("properties", {})
            if not props:
                self.skipTest("baseline payload has no properties")
            name = next(iter(props))
            props[name] = {"type": new_type}
        problems = check_compat.diff(base, cur)
        self.assertTrue(any("field type changed" in p for p in problems), problems)

    def test_field_made_required(self) -> None:
        base = _copy()
        cur = _copy()
        for doc in (base, cur):
            payload = _first_payload(doc)
            payload.setdefault("properties", {})["compat_opt"] = {"type": "string"}
        _first_payload(cur)["required"] = _first_payload(cur).get("required", []) + [
            "compat_opt"
        ]
        problems = check_compat.diff(base, cur)
        self.assertTrue(
            any("field made required: compat_opt" in p for p in problems), problems
        )

    def test_required_field_added(self) -> None:
        base = _copy()
        cur = _copy()
        # Field absent from baseline entirely, required in current -> breaking.
        payload = _first_payload(cur)
        payload.setdefault("properties", {})["new_req"] = {"type": "string"}
        payload["required"] = payload.get("required", []) + ["new_req"]
        problems = check_compat.diff(base, cur)
        self.assertTrue(
            any("required field added: new_req" in p for p in problems), problems
        )

    def test_enum_narrowed(self) -> None:
        base = _copy()
        cur = _copy()
        for doc, values in ((base, ["a", "b", "c"]), (cur, ["a", "b"])):
            payload = _first_payload(doc)
            payload.setdefault("properties", {})["mode"] = {
                "type": "string",
                "enum": values,
            }
        problems = check_compat.diff(base, cur)
        self.assertTrue(any("enum narrowed: mode" in p for p in problems), problems)

    def test_event_type_removed_entirely(self) -> None:
        base = _copy()
        cur = _copy()
        event_type = next(iter(base["events"]))
        del cur["events"][event_type]
        problems = check_compat.diff(base, cur)
        self.assertIn(f"{event_type}: event type removed entirely", problems)

    def test_major_version_removed(self) -> None:
        base = _copy()
        cur = _copy()
        event_type = next(iter(base["events"]))
        entry = base["events"][event_type][0]
        cur["events"][event_type] = [
            e for e in cur["events"][event_type] if e["major"] != entry["major"]
        ]
        problems = check_compat.diff(base, cur)
        self.assertIn(f"{event_type} v{entry['major']}: major version removed", problems)


class TestDiffEnvelope(unittest.TestCase):
    def test_envelope_field_removed(self) -> None:
        base = _copy()
        cur = _copy()
        props = cur["envelope"].get("properties", {})
        if not props:
            self.skipTest("envelope has no properties")
        name = next(iter(props))
        del props[name]
        cur["envelope"]["required"] = [
            r for r in cur["envelope"].get("required", []) if r != name
        ]
        problems = check_compat.diff(base, cur)
        self.assertIn(f"envelope field removed: {name}", problems)

    def test_envelope_field_type_changed(self) -> None:
        base = _copy()
        cur = _copy()
        props = base["envelope"].get("properties", {})
        if not props:
            self.skipTest("envelope has no properties")
        name = next(iter(props))
        base["envelope"]["properties"][name] = {"type": "string"}
        cur["envelope"]["properties"][name] = {"type": "integer"}
        problems = check_compat.diff(base, cur)
        self.assertIn(f"envelope field type changed: {name}", problems)

    def test_envelope_optional_field_made_required(self) -> None:
        base = _copy()
        cur = _copy()
        b_props = base["envelope"].get("properties", {})
        optional = [
            n for n in b_props if n not in base["envelope"].get("required", [])
        ]
        if not optional:
            self.skipTest("envelope has no optional fields")
        name = optional[0]
        cur["envelope"]["required"] = cur["envelope"].get("required", []) + [name]
        problems = check_compat.diff(base, cur)
        self.assertIn(f"envelope field made required: {name}", problems)

    def test_envelope_required_field_added(self) -> None:
        base = _copy()
        cur = _copy()
        cur["envelope"].setdefault("properties", {})["extra"] = {"type": "string"}
        cur["envelope"]["required"] = cur["envelope"].get("required", []) + ["extra"]
        problems = check_compat.diff(base, cur)
        self.assertIn("envelope required field added: extra", problems)

    def test_envelope_major_bump_permits_any_change(self) -> None:
        base = _copy()
        cur = _copy()
        cur["envelope_version"] = "2.0.0"
        props = cur["envelope"].get("properties", {})
        if props:
            cur["envelope"]["properties"] = {}
            cur["envelope"]["required"] = []
        self.assertEqual(check_compat.diff(base, cur), [])


class TestMainExitCodes(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)

    def _write(self, name: str, doc: dict) -> Path:
        path = self.root / name
        path.write_text(json.dumps(doc), encoding="utf-8")
        return path

    def test_identical_passes(self) -> None:
        baseline = self._write("baseline.json", build_document())
        current = self._write("current.json", build_document())
        rc = check_compat.main(
            ["--baseline", str(baseline), "--current", str(current)]
        )
        self.assertEqual(rc, check_compat.EXIT_COMPATIBLE)
        self.assertEqual(rc, 0)

    def test_breaking_fails(self) -> None:
        baseline = _copy()
        current = _copy()
        props = _first_payload(current).get("properties", {})
        if props:
            name = next(iter(props))
            del props[name]
        current_path = self._write("current.json", current)
        baseline_path = self._write("baseline.json", baseline)
        with redirect_stdout(io.StringIO()):
            rc = check_compat.main(
                ["--baseline", str(baseline_path), "--current", str(current_path)]
            )
        self.assertEqual(rc, check_compat.EXIT_BREAKING)
        self.assertEqual(rc, 1)

    def test_missing_baseline_is_usage_error(self) -> None:
        with redirect_stderr(io.StringIO()):
            rc = check_compat.main(["--baseline", str(self.root / "nope.json")])
        self.assertEqual(rc, check_compat.EXIT_USAGE)
        self.assertEqual(rc, 2)

    def test_real_repo_models_match_baseline(self) -> None:
        # Regression: the pydantic models must be compatible with the
        # committed baseline so `python scripts/check_compat.py` exits 0.
        with redirect_stdout(io.StringIO()):
            rc = check_compat.main([])
        self.assertEqual(rc, 0)

    def test_default_current_is_built_from_models(self) -> None:
        # Default mode must build the current schema from the models in
        # memory; a stale checked-in export must not mask a breaking change.
        baseline_path = self._write("baseline.json", build_document())
        broken = _copy()
        event_type = next(iter(broken["events"]))
        del broken["events"][event_type]

        with (
            mock.patch.object(check_compat, "DEFAULT_BASELINE", baseline_path),
            mock.patch.object(check_compat, "build_document", return_value=broken),
            redirect_stdout(io.StringIO()),
        ):
            rc = check_compat.main([])
        self.assertEqual(rc, check_compat.EXIT_BREAKING)

    def test_explicit_missing_current_is_usage_error(self) -> None:
        baseline_path = self._write("baseline.json", build_document())
        with redirect_stderr(io.StringIO()):
            rc = check_compat.main(
                [
                    "--baseline",
                    str(baseline_path),
                    "--current",
                    str(self.root / "nope.json"),
                ]
            )
        self.assertEqual(rc, check_compat.EXIT_USAGE)


if __name__ == "__main__":
    unittest.main()
