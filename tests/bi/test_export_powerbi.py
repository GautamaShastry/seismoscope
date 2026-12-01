"""Verify the private BI export using synthetic Gold inputs."""

from __future__ import annotations

import csv
import unittest
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory

from scripts.export_powerbi import ExportError, export_gold, reconcile_gold
from seismoscope_eda.profile import ManifestInput
from seismoscope_gold.analytics import build_release
from seismoscope_gold.geography import build_grid
from tests.data_quality.test_gold import DAY, event, geography


class PowerBiExportTests(unittest.TestCase):
    def setUp(self) -> None:
        self.release = build_release(
            [
                event("onshore", -120, magnitude=4.2),
                event("ocean", -123, magnitude=None, depth=-1),
                event("neighbor", -115, magnitude=-0.1),
            ],
            geography(),
            build_grid(3),
            date_end=DAY,
        )
        start = datetime(2024, 1, 1, tzinfo=UTC).isoformat()
        end = datetime(2024, 1, 2, tzinfo=UTC).isoformat()
        self.source = ManifestInput("fixture", "fixture", "fixture", "fixture", end, start, end, 3)

    def test_sql_reconciles_each_independent_geography(self) -> None:
        actual = reconcile_gold(self.release)
        self.assertEqual(actual, {"fact_events": 3, "known_magnitudes": 2, "county_events": 3, "h3_events": 3})
        with self.assertRaisesRegex(ExportError, "county and H3"):
            reconcile_gold(replace(self.release, activity=self.release.activity[1:]))

    def test_csv_export_preserves_null_signed_values_and_region_keys(self) -> None:
        with TemporaryDirectory() as tmp:
            path = Path(tmp)
            export_gold(self.release, self.source, path)
            with (path / "earthquakes.csv").open(encoding="utf-8", newline="") as handle:
                events = {row["Event ID"]: row for row in csv.DictReader(handle)}
            self.assertEqual(events["onshore"]["Region Key"], "06001")
            self.assertEqual(events["ocean"]["Region Key"], "offshore")
            self.assertEqual(events["neighbor"]["Region Key"], "outside_california")
            self.assertEqual(events["ocean"]["Magnitude"], "")
            self.assertEqual(events["neighbor"]["Magnitude"], "-0.1")
            with (path / "calendar.csv").open(encoding="utf-8", newline="") as handle:
                self.assertEqual(next(csv.DictReader(handle))["Date"], "2024-01-01")
