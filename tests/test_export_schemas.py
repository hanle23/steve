"""Tests for the JSON Schema exporter (scripts/export_schemas.py)."""

from __future__ import annotations

import io
import json
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path

from scripts import export_schemas


class TestExportSchemas(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)
        self.output = self.root / "events.schemas.json"
        self.baseline = self.root / "events.schemas.baseline.json"

    def test_write_and_check_up_to_date(self) -> None:
        with redirect_stdout(io.StringIO()):
            rc = export_schemas.main(["--output", str(self.output)])
        self.assertEqual(rc, 0)

        with redirect_stdout(io.StringIO()):
            rc = export_schemas.main(["--output", str(self.output), "--check"])
        self.assertEqual(rc, 0)

    def test_check_fails_when_export_is_stale(self) -> None:
        self.output.write_text('{"stale": true}\n', encoding="utf-8")
        with redirect_stderr(io.StringIO()) as err:
            rc = export_schemas.main(["--output", str(self.output), "--check"])
        self.assertEqual(rc, 1)
        self.assertIn("stale", err.getvalue())

    def test_check_fails_when_export_is_missing(self) -> None:
        missing = self.root / "missing.json"
        with redirect_stderr(io.StringIO()):
            rc = export_schemas.main(["--output", str(missing), "--check"])
        self.assertEqual(rc, 1)
        self.assertFalse(missing.exists())

    def test_write_baseline_writes_both_files(self) -> None:
        with redirect_stdout(io.StringIO()):
            rc = export_schemas.main(
                [
                    "--output",
                    str(self.output),
                    "--baseline",
                    str(self.baseline),
                    "--write-baseline",
                ]
            )
        self.assertEqual(rc, 0)
        expected = json.dumps(export_schemas.build_document(), indent=2) + "\n"
        self.assertEqual(self.output.read_text(encoding="utf-8"), expected)
        self.assertEqual(self.baseline.read_text(encoding="utf-8"), expected)


if __name__ == "__main__":
    unittest.main()
