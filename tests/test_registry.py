"""Tests for the event registry, encode/decode, and payload types."""

from __future__ import annotations

import json
import unittest

from pydantic import BaseModel, Field, ValidationError

from shared.events import (
    DEFAULT_REGISTRY,
    Envelope,
    EnvelopeValidationError,
    EventRegistry,
    EventSchemaError,
    PayloadValidationError,
    UnknownEventError,
    UnsupportedVersionError,
    decode,
    encode,
)
from shared.events.types.system import SystemHeartbeat
from shared.events.types.vision import PersonEntered, PersonLeft


class TestEventRegistry(unittest.TestCase):
    def setUp(self) -> None:
        self.registry = EventRegistry()

    def test_register_and_lookup(self) -> None:
        @self.registry.register("vision.person_entered", "1.0.0")
        class Entered(BaseModel):
            zone: str

        model = self.registry.lookup("vision.person_entered", "1.0.0")
        self.assertIs(model, Entered)

    def test_lookup_accepts_any_minor_patch(self) -> None:
        @self.registry.register("vision.person_entered", "1.0.0")
        class Entered(BaseModel):
            zone: str

        for v in ("1.0.0", "1.2.3", "1.99.0"):
            self.assertIs(
                self.registry.lookup("vision.person_entered", v), Entered
            )

    def test_register_v2_via_decorator(self) -> None:
        @self.registry.register("vision.person_entered", "1.0.0")
        class EnteredV1(BaseModel):
            zone: str

        @self.registry.register("vision.person_entered", "2.0.0")
        class EnteredV2(BaseModel):
            zone: str

        self.assertIs(
            self.registry.lookup("vision.person_entered", "1.0.0"), EnteredV1
        )
        self.assertIs(
            self.registry.lookup("vision.person_entered", "2.0.0"), EnteredV2
        )
        # The v1 registration is untouched.
        self.assertEqual(
            self.registry.versions_for("vision.person_entered"), ["1.0.0", "2.0.0"]
        )

    def test_re_register_same_model_raises(self) -> None:
        @self.registry.register("vision.person_entered", "1.0.0")
        class Entered(BaseModel):
            zone: str

        with self.assertRaises(ValueError):
            self.registry.register("vision.person_entered", "1.1.0")(Entered)

    def test_duplicate_key_raises(self) -> None:
        @self.registry.register("vision.person_entered", "1.0.0")
        class First(BaseModel):
            zone: str

        with self.assertRaises(ValueError):

            @self.registry.register("vision.person_entered", "1.5.0")
            class Second(BaseModel):
                zone: str

    def test_register_rejects_bad_event_type(self) -> None:
        # Validation is eager so mistakes surface at import time.
        with self.assertRaises(ValueError):
            self.registry.register("vision.>", "1.0.0")
        with self.assertRaises(ValueError):
            self.registry.register("Vision.Foo", "1.0.0")
        with self.assertRaises(ValueError):
            self.registry.register("nodots", "1.0.0")

    def test_register_rejects_bad_semver(self) -> None:
        with self.assertRaises(ValueError):
            self.registry.register("vision.test", "banana")
        with self.assertRaises(ValueError):
            self.registry.register("vision.test", "1.2")

    def test_register_rejects_non_model(self) -> None:
        with self.assertRaises(TypeError):
            self.registry.register("vision.test", "1.0.0")(dict)

    def test_lookup_unknown_type(self) -> None:
        with self.assertRaises(UnknownEventError):
            self.registry.lookup("vision.nobody_home", "1.0.0")

    def test_lookup_unsupported_major(self) -> None:
        @self.registry.register("vision.person_entered", "1.0.0")
        class Entered(BaseModel):
            zone: str

        with self.assertRaises(UnsupportedVersionError):
            self.registry.lookup("vision.person_entered", "2.0.0")

    def test_lookup_bad_version_string(self) -> None:
        # "garbage" is not semver at all -> ValueError from major_of,
        # not a schema error (the envelope itself would reject it first).
        with self.assertRaises(ValueError):
            self.registry.lookup("vision.person_entered", "garbage")

    def test_versions_for(self) -> None:
        @self.registry.register("vision.person_entered", "1.0.0")
        class Entered(BaseModel):
            zone: str

        self.assertEqual(self.registry.versions_for("vision.person_entered"), ["1.0.0"])
        self.assertEqual(self.registry.versions_for("vision.nope"), [])

    def test_registered_version(self) -> None:
        @self.registry.register("vision.person_entered", "1.4.2")
        class Entered(BaseModel):
            zone: str

        self.assertEqual(
            self.registry.registered_version("vision.person_entered"), "1.4.2"
        )
        self.assertIsNone(self.registry.registered_version("vision.nope"))

    def test_reverse_lookups(self) -> None:
        @self.registry.register("vision.person_entered", "1.0.0")
        class Entered(BaseModel):
            zone: str

        self.assertTrue(self.registry.is_registered(Entered))
        self.assertFalse(self.registry.is_registered(SystemHeartbeat))
        self.assertEqual(
            self.registry.version_for_model(Entered), "1.0.0"
        )
        self.assertEqual(
            self.registry.event_type_for_model(Entered), "vision.person_entered"
        )
        self.assertIsNone(self.registry.version_for_model(SystemHeartbeat))
        self.assertIsNone(self.registry.event_type_for_model(SystemHeartbeat))

    def test_items_and_len_and_contains(self) -> None:
        @self.registry.register("vision.person_entered", "1.0.0")
        class Entered(BaseModel):
            zone: str

        @self.registry.register("vision.person_left", "1.0.0")
        class Left(BaseModel):
            zone: str

        self.assertEqual(len(self.registry), 2)
        items = self.registry.items()
        self.assertEqual(
            items,
            [
                ("vision.person_entered", "1.0.0", Entered),
                ("vision.person_left", "1.0.0", Left),
            ],
        )
        self.assertIn(("vision.person_entered", 1), self.registry)
        self.assertNotIn(("vision.nope", 1), self.registry)
        self.assertEqual(self.registry.known_types(), {"vision.person_entered", "vision.person_left"})


class TestBuiltinRegistrations(unittest.TestCase):
    def test_builtins_registered(self) -> None:
        for model, event_type in [
            (PersonEntered, "vision.person_entered"),
            (PersonLeft, "vision.person_left"),
            (SystemHeartbeat, "system.heartbeat"),
        ]:
            self.assertTrue(DEFAULT_REGISTRY.is_registered(model))
            self.assertEqual(
                DEFAULT_REGISTRY.event_type_for_model(model), event_type
            )
            self.assertEqual(
                DEFAULT_REGISTRY.version_for_model(model), "1.0.0"
            )


class TestEncode(unittest.TestCase):
    def setUp(self) -> None:
        self.registry = EventRegistry()

        @self.registry.register("vision.person_entered", "1.0.0")
        class Entered(BaseModel):
            zone: str
            camera: str

        self.entered = Entered

    def test_encode_returns_json_safe_wire_form(self) -> None:
        wire = encode(
            self.registry,
            self.entered(zone="front_door", camera="cam-1"),
            source="vision-svc",
        )
        self.assertIsInstance(wire, dict)
        # Round-trips through json.dumps without a custom encoder.
        json.dumps(wire)
        self.assertEqual(wire["type"], "vision.person_entered")
        self.assertEqual(wire["v"], "1.0.0")
        self.assertEqual(wire["source"], "vision-svc")
        self.assertEqual(wire["payload"], {"zone": "front_door", "camera": "cam-1"})
        self.assertTrue(wire["id"])
        self.assertIsInstance(wire["ts_ns"], int)

    def test_encode_coerces_on_the_wire(self) -> None:
        # An int confidence on the wire decodes back as a float.
        @self.registry.register("vision.detection", "1.0.0")
        class Detection(BaseModel):
            score: float

        wire = encode(self.registry, Detection(score=1), source="vision-svc")
        json.dumps(wire)
        self.assertEqual(wire["payload"]["score"], 1)
        # Decoding coerces to float.
        _, instance = decode(self.registry, json.dumps(wire))
        self.assertIsInstance(instance.score, float)
        self.assertEqual(instance.score, 1.0)

    def test_encode_unregistered_model_raises(self) -> None:
        class Random(BaseModel):
            x: int

        with self.assertRaises(UnknownEventError):
            encode(self.registry, Random(x=1), source="vision-svc")

    def test_encode_passes_through_optional_fields(self) -> None:
        wire = encode(
            self.registry,
            self.entered(zone="front_door", camera="cam-1"),
            source="vision-svc",
            correlation_id="corr-1",
            confidence=0.9,
        )
        self.assertEqual(wire["correlation_id"], "corr-1")
        self.assertEqual(wire["confidence"], 0.9)


class TestDecode(unittest.TestCase):
    def setUp(self) -> None:
        self.registry = EventRegistry()

        @self.registry.register("vision.person_entered", "1.0.0")
        class Entered(BaseModel):
            zone: str
            camera: str

        @self.registry.register("vision.person_entered", "2.0.0")
        class EnteredV2(BaseModel):
            zone: str
            camera: str
            dwell_seconds: float

        self.entered = Entered
        self.entered_v2 = EnteredV2

    def _wire(self, **overrides) -> str:
        data = {
            "id": "evt-1",
            "type": "vision.person_entered",
            "v": "1.0.0",
            "ts_ns": 1_700_000_000_000_000_000,
            "source": "vision-svc",
            "payload": {"zone": "front_door", "camera": "cam-1"},
        }
        data.update(overrides)
        return json.dumps(data)

    def test_decode_round_trip(self) -> None:
        env, instance = decode(self.registry, self._wire())
        self.assertIsInstance(env, Envelope)
        self.assertEqual(env.id, "evt-1")
        self.assertEqual(env.ts_ns, 1_700_000_000_000_000_000)
        self.assertIsInstance(instance, self.entered)
        self.assertEqual(instance.zone, "front_door")

    def test_decode_accepts_bytes(self) -> None:
        env, instance = decode(self.registry, self._wire().encode("utf-8"))
        self.assertEqual(instance.zone, "front_door")

    def test_decode_preserves_producer_id_and_timestamp(self) -> None:
        env, _ = decode(self.registry, self._wire())
        self.assertEqual(env.id, "evt-1")
        self.assertEqual(env.ts_ns, 1_700_000_000_000_000_000)

    def test_decode_v2_payload_never_labelled_v1(self) -> None:
        wire = self._wire(
            v="2.0.0",
            payload={"zone": "front_door", "camera": "cam-1", "dwell_seconds": 5.0},
        )
        env, instance = decode(self.registry, wire)
        self.assertEqual(env.v, "2.0.0")
        self.assertIsInstance(instance, self.entered_v2)
        self.assertEqual(instance.dwell_seconds, 5.0)

    def test_decode_v2_major_does_not_fall_back_to_v1(self) -> None:
        # A v2 message with a v1-shaped payload must not decode as v1.
        wire = self._wire(v="2.0.0", payload={"zone": "front_door", "camera": "cam-1"})
        with self.assertRaises(PayloadValidationError):
            decode(self.registry, wire)

    def test_decode_ignores_unknown_fields(self) -> None:
        wire = self._wire(
            trace_id="abc",
            payload={"zone": "front_door", "camera": "cam-1", "extra": 1},
        )
        env, instance = decode(self.registry, wire)
        self.assertEqual(instance.zone, "front_door")

    def test_decode_invalid_json_raises(self) -> None:
        with self.assertRaises(EventSchemaError):
            decode(self.registry, "not json {")

    def test_decode_non_object_raises(self) -> None:
        with self.assertRaises(EventSchemaError):
            decode(self.registry, "[1, 2, 3]")

    def test_decode_invalid_utf8_raises(self) -> None:
        with self.assertRaises(EventSchemaError):
            decode(self.registry, b"\xff\xfe\xfd")

    def test_decode_bad_envelope_raises_custom_error(self) -> None:
        # Missing required envelope fields (id, v, ts_ns).
        wire = json.dumps({"type": "vision.person_entered", "source": "vision-svc", "payload": {}})
        with self.assertRaises(EnvelopeValidationError) as ctx:
            decode(self.registry, wire)
        # The underlying pydantic error is preserved as .cause.
        self.assertIsInstance(ctx.exception.cause, ValidationError)

    def test_decode_bad_version_raises_envelope_error(self) -> None:
        wire = self._wire(v="banana")
        with self.assertRaises(EnvelopeValidationError):
            decode(self.registry, wire)

    def test_decode_unknown_type_raises(self) -> None:
        wire = self._wire(type="vision.nobody_home")
        with self.assertRaises(UnknownEventError):
            decode(self.registry, wire)

    def test_decode_unsupported_major_raises(self) -> None:
        wire = self._wire(
            v="3.0.0",
            payload={"zone": "front_door", "camera": "cam-1"},
        )
        with self.assertRaises(UnsupportedVersionError):
            decode(self.registry, wire)

    def test_decode_bad_payload_raises(self) -> None:
        wire = self._wire(payload={"zone": "front_door"})  # camera missing
        with self.assertRaises(PayloadValidationError):
            decode(self.registry, wire)

    def test_decode_errors_are_schema_errors(self) -> None:
        # All boundary failures derive from EventSchemaError so callers
        # can dead-letter them with one except clause.
        for bad in ("not json", "[1]", self._wire(type="vision.nope"), self._wire(v="banana")):
            with self.assertRaises(EventSchemaError):
                decode(self.registry, bad)

    def test_decode_builtin_event(self) -> None:
        wire = json.dumps(
            {
                "id": "evt-2",
                "type": "vision.person_entered",
                "v": "1.0.0",
                "ts_ns": 1,
                "source": "vision-svc",
                "payload": {"zone": "front_door", "camera": "cam-1", "confidence": 0.8},
            }
        )
        env, instance = decode(DEFAULT_REGISTRY, wire)
        self.assertIsInstance(instance, PersonEntered)
        self.assertEqual(instance.confidence, 0.8)
