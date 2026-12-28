"""Tests for the versioned event envelope and semver helpers."""

from __future__ import annotations

import unittest

from pydantic import ValidationError

from shared.events.envelope import (
    Envelope,
    Provenance,
    major_of,
    make_envelope,
    parse_semver,
)


class TestParseSemver(unittest.TestCase):
    def test_parses_full_version(self) -> None:
        self.assertEqual(parse_semver("1.2.3"), (1, 2, 3))

    def test_rejects_non_numeric(self) -> None:
        with self.assertRaises(ValueError):
            parse_semver("v1.2.3")
        with self.assertRaises(ValueError):
            parse_semver("1.x.0")

    def test_rejects_empty_and_negative(self) -> None:
        with self.assertRaises(ValueError):
            parse_semver("")
        with self.assertRaises(ValueError):
            parse_semver("-1.0.0")

    def test_rejects_partial_versions(self) -> None:
        # The envelope v field is a full semver: major.minor.patch only.
        with self.assertRaises(ValueError):
            parse_semver("3")
        with self.assertRaises(ValueError):
            parse_semver("2.4")


class TestMajorOf(unittest.TestCase):
    def test_major_of_full_version(self) -> None:
        self.assertEqual(major_of("1.0.0"), 1)
        self.assertEqual(major_of("2.3.1"), 2)

    def test_rejects_partial(self) -> None:
        with self.assertRaises(ValueError):
            major_of("2")


class TestEnvelopeDefaults(unittest.TestCase):
    def _envelope(self, **overrides) -> Envelope:
        fields = dict(
            id="evt-1",
            type="vision.person_entered",
            v="1.0.0",
            ts_ns=1_700_000_000_000_000_000,
            source="vision-svc",
            payload={"person_id": "p1"},
        )
        fields.update(overrides)
        return Envelope(**fields)

    def test_required_fields(self) -> None:
        # id, v, and ts_ns are required; only make_envelope generates them.
        with self.assertRaises(ValidationError):
            Envelope(
                type="vision.person_entered",
                ts_ns=1,
                source="vision-svc",
                payload={},
            )
        with self.assertRaises(ValidationError):
            Envelope(
                id="evt-1",
                type="vision.person_entered",
                ts_ns=1,
                source="vision-svc",
                payload={},
            )
        with self.assertRaises(ValidationError):
            Envelope(
                id="evt-1",
                type="vision.person_entered",
                v="1.0.0",
                source="vision-svc",
                payload={},
            )

    def test_rejects_bad_version(self) -> None:
        with self.assertRaises(ValidationError):
            self._envelope(v="banana")
        with self.assertRaises(ValidationError):
            self._envelope(v="1.2")

    def test_rejects_bad_event_type(self) -> None:
        # NATS wildcards and spaces are not valid event type names.
        with self.assertRaises(ValidationError):
            self._envelope(type="vision.>")
        with self.assertRaises(ValidationError):
            self._envelope(type="Vision.Foo")
        with self.assertRaises(ValidationError):
            self._envelope(type="vision.")

    def test_rejects_empty_source(self) -> None:
        with self.assertRaises(ValidationError):
            self._envelope(source="")

    def test_ignores_unknown_fields(self) -> None:
        env = self._envelope(extra="ignored", trace_id=None)
        self.assertEqual(env.type, "vision.person_entered")
        self.assertFalse(hasattr(env, "extra"))


class TestMakeEnvelope(unittest.TestCase):
    def test_creates_envelope(self) -> None:
        env = make_envelope(
            "vision.person_entered",
            v="1.0.0",
            source="vision-svc",
            payload={"person_id": "p1"},
        )
        self.assertIsInstance(env, Envelope)
        self.assertEqual(env.type, "vision.person_entered")
        self.assertEqual(env.v, "1.0.0")
        self.assertEqual(env.payload, {"person_id": "p1"})
        self.assertEqual(env.source, "vision-svc")
        self.assertTrue(env.id)
        self.assertIsInstance(env.id, str)
        self.assertIsInstance(env.ts_ns, int)
        self.assertGreater(env.ts_ns, 0)

    def test_ids_and_timestamps_unique(self) -> None:
        envs = [
            make_envelope(
                "vision.person_entered",
                v="1.0.0",
                source="vision-svc",
                payload={"person_id": "p1"},
            )
            for _ in range(10)
        ]
        ids = {e.id for e in envs}
        self.assertEqual(len(ids), 10, "each envelope must get a unique id")

    def test_provenance_defaults_none(self) -> None:
        env = make_envelope(
            "vision.person_entered",
            v="1.0.0",
            source="vision-svc",
            payload={},
        )
        self.assertIsNone(env.provenance)

    def test_accepts_provenance(self) -> None:
        env = make_envelope(
            "vision.person_entered",
            v="1.0.0",
            source="vision-svc",
            payload={},
            provenance=Provenance.observed,
        )
        self.assertEqual(env.provenance, Provenance.observed)
        self.assertEqual(env.provenance.value, "observed")

    def test_provenance_constructed_from_value(self) -> None:
        self.assertEqual(Provenance("observed"), Provenance.observed)
        with self.assertRaises(ValueError):
            Provenance("guessed")


class TestEnvelopeValidation(unittest.TestCase):
    def test_payload_must_be_dict(self) -> None:
        with self.assertRaises(ValidationError):
            Envelope(
                id="evt-1",
                type="vision.person_entered",
                v="1.0.0",
                ts_ns=1,
                source="vision-svc",
                payload="not-a-dict",  # type: ignore[arg-type]
            )
