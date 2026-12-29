"""Tests for bus subject naming rules."""

from __future__ import annotations

import unittest

from shared.bus.subjects import (
    DEFAULT_SUBJECT_PREFIX,
    event_filter,
    event_subject,
    heartbeat_subject,
    validate_subject_prefix,
)


class TestSubjects(unittest.TestCase):
    def test_default_event_subject(self) -> None:
        self.assertEqual(DEFAULT_SUBJECT_PREFIX, "steve")
        self.assertEqual(
            event_subject("vision.person_entered"), "steve.events.vision.person_entered"
        )
        self.assertEqual(heartbeat_subject(), "steve.events.system.heartbeat")

    def test_custom_prefix(self) -> None:
        self.assertEqual(
            event_subject("system.heartbeat", "test_prefix"), "test_prefix.events.system.heartbeat"
        )

    def test_filters(self) -> None:
        self.assertEqual(event_filter("vision.>"), "steve.events.vision.>")
        self.assertEqual(event_filter(">", "x"), "x.events.>")
        self.assertEqual(
            event_filter("vision.person_entered"), "steve.events.vision.person_entered"
        )

    def test_invalid_values(self) -> None:
        with self.assertRaises(ValueError):
            validate_subject_prefix("Bad.Prefix")
        with self.assertRaises(ValueError):
            event_subject("Bad Event")
        with self.assertRaises(ValueError):
            event_filter("vision.>.other")
        with self.assertRaises(ValueError):
            event_filter("*..>")


if __name__ == "__main__":
    unittest.main()
