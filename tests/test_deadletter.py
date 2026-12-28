"""Tests for dead-letter handling."""

from __future__ import annotations

import json
import tempfile
import unittest
from dataclasses import FrozenInstanceError
from pathlib import Path

from shared.events.deadletter import (
    DeadLetter,
    FileDeadLetterQueue,
    InMemoryDeadLetterQueue,
    _safe_describe,
    receive_or_deadletter,
)
from shared.events import DEFAULT_REGISTRY, Envelope


class TestDeadLetterRecord(unittest.TestCase):
    def test_defaults(self) -> None:
        dl = DeadLetter(raw="{}", error="boom", error_type="ValueError")
        self.assertIsNone(dl.event_type)
        self.assertIsNone(dl.version)
        self.assertIsInstance(dl.ts_ns, int)
        self.assertGreater(dl.ts_ns, 0)

    def test_is_frozen(self) -> None:
        dl = DeadLetter(raw="{}", error="boom", error_type="ValueError")
        with self.assertRaises(FrozenInstanceError):
            dl.raw = "changed"  # type: ignore[misc]

    def test_to_json_round_trip(self) -> None:
        dl = DeadLetter(
            raw='{"type": "x"}',
            error="bad payload",
            error_type="PayloadValidationError",
            event_type="x.y",
            version="1.0.0",
        )
        restored = DeadLetter.from_json(dl.to_json())
        self.assertEqual(restored, dl)

    def test_to_json_is_json(self) -> None:
        dl = DeadLetter(raw="raw text", error="e", error_type="T")
        d = json.loads(dl.to_json())
        self.assertEqual(d["raw"], "raw text")
        self.assertEqual(d["error_type"], "T")


class TestInMemoryDeadLetterQueue(unittest.TestCase):
    def test_append_and_records(self) -> None:
        q = InMemoryDeadLetterQueue()
        dl = DeadLetter(raw="{}", error="e", error_type="T")
        q.append(dl)
        self.assertEqual(q.records, [dl])

    def test_starts_empty(self) -> None:
        q = InMemoryDeadLetterQueue()
        self.assertEqual(q.records, [])


class TestFileDeadLetterQueue(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)

    def test_creates_parent_dirs_on_init(self) -> None:
        path = self.root / "nested" / "dir" / "dlq.jsonl"
        FileDeadLetterQueue(path)
        self.assertTrue(path.parent.is_dir())

    def test_read_missing_file_returns_empty(self) -> None:
        q = FileDeadLetterQueue(self.root / "dlq.jsonl")
        self.assertEqual(q.read(), [])

    def test_append_writes_jsonl_and_read_round_trips(self) -> None:
        path = self.root / "dlq.jsonl"
        q = FileDeadLetterQueue(path)
        r1 = DeadLetter(raw="one", error="e1", error_type="A")
        r2 = DeadLetter(raw="two", error="e2", error_type="B")
        q.append(r1)
        q.append(r2)
        records = q.read()
        self.assertEqual(records, [r1, r2])

    def test_blank_lines_skipped(self) -> None:
        path = self.root / "dlq.jsonl"
        path.write_text('{"raw": "x", "error": "e", "error_type": "T"}\n\n', encoding="utf-8")
        q = FileDeadLetterQueue(path)
        self.assertEqual(len(q.read()), 1)


class TestSafeDescribe(unittest.TestCase):
    def test_extracts_type_and_version_from_json(self) -> None:
        text, etype, ver = _safe_describe(
            b'{"type": "vision.person_entered", "v": "1.0.0"}'
        )
        self.assertEqual(etype, "vision.person_entered")
        self.assertEqual(ver, "1.0.0")

    def test_garbage_returns_none_fields(self) -> None:
        text, etype, ver = _safe_describe(b"not json at all")
        self.assertEqual(etype, None)
        self.assertEqual(ver, None)
        self.assertIn("not json", text)

    def test_non_dict_json_returns_none_fields(self) -> None:
        text, etype, ver = _safe_describe(b"[1, 2, 3]")
        self.assertEqual(etype, None)
        self.assertEqual(ver, None)

    def test_accepts_str_input(self) -> None:
        text, etype, ver = _safe_describe('{"type": "x.y", "v": "2.1.0"}')
        self.assertEqual(etype, "x.y")
        self.assertEqual(ver, "2.1.0")


class TestReceiveOrDeadletter(unittest.TestCase):
    def setUp(self) -> None:
        self.dlq = InMemoryDeadLetterQueue()

    @staticmethod
    def _wire(**overrides) -> str:
        """A complete, valid envelope on the wire."""
        data = {
            "id": "evt-1",
            "type": "system.heartbeat",
            "v": "1.0.0",
            "ts_ns": 1_700_000_000_000_000_000,
            "source": "svc",
            "payload": {"service": "svc"},
        }
        data.update(overrides)
        return json.dumps(data)

    def test_valid_message_returns_envelope_and_payload(self) -> None:
        result = receive_or_deadletter(DEFAULT_REGISTRY, self._wire(), self.dlq)
        self.assertIsNotNone(result)
        env, payload = result  # type: ignore[misc]
        self.assertIsInstance(env, Envelope)
        self.assertEqual(payload.service, "svc")
        self.assertEqual(self.dlq.records, [])

    def test_accepts_bytes(self) -> None:
        result = receive_or_deadletter(
            DEFAULT_REGISTRY, self._wire().encode("utf-8"), self.dlq
        )
        self.assertIsNotNone(result)
        self.assertEqual(self.dlq.records, [])

    def test_invalid_json_deadletters_without_raising(self) -> None:
        result = receive_or_deadletter(DEFAULT_REGISTRY, b"not json", self.dlq)
        self.assertIsNone(result)
        self.assertEqual(len(self.dlq.records), 1)
        rec = self.dlq.records[0]
        self.assertEqual(rec.error_type, "EventSchemaError")
        self.assertIsNone(rec.event_type)
        self.assertIsNone(rec.version)

    def test_bad_envelope_deadletters_with_custom_error_type(self) -> None:
        # Missing required envelope fields (id, v, ts_ns).
        result = receive_or_deadletter(
            DEFAULT_REGISTRY, '{"type": "system.heartbeat"}', self.dlq
        )
        self.assertIsNone(result)
        rec = self.dlq.records[0]
        self.assertEqual(rec.error_type, "EnvelopeValidationError")

    def test_unknown_type_deadletter_keeps_type(self) -> None:
        raw = self._wire(type="nope.nope")
        result = receive_or_deadletter(DEFAULT_REGISTRY, raw, self.dlq)
        self.assertIsNone(result)
        rec = self.dlq.records[0]
        self.assertEqual(rec.event_type, "nope.nope")
        self.assertEqual(rec.error_type, "UnknownEventError")

    def test_unsupported_major_deadletter_keeps_version(self) -> None:
        raw = self._wire(v="2.0.0")
        result = receive_or_deadletter(DEFAULT_REGISTRY, raw, self.dlq)
        self.assertIsNone(result)
        rec = self.dlq.records[0]
        self.assertEqual(rec.version, "2.0.0")
        self.assertEqual(rec.error_type, "UnsupportedVersionError")

    def test_bad_payload_fields_deadletter(self) -> None:
        raw = self._wire(type="vision.person_entered", payload={})
        result = receive_or_deadletter(DEFAULT_REGISTRY, raw, self.dlq)
        self.assertIsNone(result)
        rec = self.dlq.records[0]
        self.assertEqual(rec.error_type, "PayloadValidationError")

    def test_does_not_catch_unexpected_errors(self) -> None:
        class ExplodingRegistry:
            def lookup(self, event_type, version):
                raise RuntimeError("boom")

        # A valid envelope gets past envelope validation so the exploding
        # lookup is actually reached.
        with self.assertRaises(RuntimeError):
            receive_or_deadletter(ExplodingRegistry(), self._wire(), self.dlq)


if __name__ == "__main__":
    unittest.main()
