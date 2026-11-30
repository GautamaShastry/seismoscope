"""Gold geometry and release tests with synthetic county/ocean boundaries."""

from __future__ import annotations

import unittest
from datetime import UTC, date, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock, patch

from shapely.geometry import box

from seismoscope_bronze.delta import SparkSession
from seismoscope_gold.analytics import SilverEvent, build_release
from seismoscope_gold.delta import load_gold
from seismoscope_gold.geography import BoundarySource, County, Geography, GeographyError, build_grid
from seismoscope_gold.references import COUNTY_FILE, load_references

DAY = date(2024, 1, 1)
INSTANT = datetime(2024, 1, 1, tzinfo=UTC)


def geography() -> Geography:
    """Synthetic shared edge at -120 and an ocean mask overlapping county water."""
    return Geography(
        (
            County("06013", "Synthetic east", box(-120, 34, -116, 40)),
            County("06001", "Synthetic west", box(-123, 34, -120, 40)),
        ),
        box(-125, 32, -122, 42),
        BoundarySource("synthetic-county", "synthetic-county-sha", "fixture"),
        BoundarySource("synthetic-ocean", "synthetic-ocean-sha", "fixture"),
    )


def event(key: str, lon: float, lat: float = 36, magnitude: float | None = 3.0, depth: float = 2) -> SilverEvent:
    return SilverEvent(
        key, f"version-{key}", INSTANT, INSTANT, INSTANT, key, lat, lon, magnitude, "ml", depth, depth < 0
    )


class GoldTests(unittest.TestCase):
    def test_county_shared_border_is_deterministic_and_ocean_wins(self) -> None:
        reference = geography()
        self.assertEqual(reference.classify(-120, 36), ("county", "06001"))
        self.assertEqual(reference.classify(-118, 36), ("county", "06013"))
        self.assertEqual(reference.classify(-122.5, 36), ("offshore", None))
        self.assertEqual(reference.classify(-115, 36), ("outside_california", None))
        with self.assertRaises(GeographyError):
            reference.classify(-125.000001, 36)

    def test_candidate_grids_cover_edges_and_retain_zero_event_cells(self) -> None:
        sizes = []
        for resolution in (3, 4, 5):
            grid = build_grid(resolution)
            sizes.append(len(grid.cells))
            for lon, lat in ((-125, 32), (-114, 42), (-114, 32), (-125, 42), (-119, 32), (-119, 42), (-125, 36)):
                self.assertIn(grid.assign(lon, lat), grid.cells)
            self.assertTrue(all(cell.clipped_area_km2 > 0 and cell.full_area_km2 > 0 for cell in grid.cells.values()))
        self.assertLess(sizes[0], sizes[1])
        self.assertLess(sizes[1], sizes[2])

    def test_release_reconciles_independent_region_types_and_keeps_null_magnitude(self) -> None:
        rows = [
            event("ca", -120, depth=-1),
            event("coast", -123, magnitude=None),
            event("outside", -115, magnitude=4.0),
        ]
        result = build_release(rows, geography(), build_grid(3), date_end=DAY)
        self.assertEqual(len({row.canonical_event_id for row in result.facts}), 3)
        self.assertEqual(len(result.counties), 2)
        self.assertGreater(len(result.cells), len(result.facts))
        self.assertEqual(result.dates[-1].calendar_date, DAY)
        self.assertEqual(result.dates[0].calendar_date, date(2000, 1, 1))
        for kind in ("county", "h3"):
            activity = result.activity_for(kind)
            self.assertEqual(sum(row.event_count for row in activity), 3)
            self.assertEqual(sum(row.magnitude_count for row in activity), 2)
        self.assertEqual(
            {row.region_id for row in result.activity_for("county")}, {"06001", "offshore", "outside_california"}
        )
        self.assertIsNone(
            next(row for row in result.activity_for("county") if row.region_id == "offshore").max_magnitude
        )
        self.assertTrue(next(row for row in result.facts if row.canonical_event_id == "ca").negative_depth)
        self.assertEqual(result, build_release(reversed(rows), geography(), build_grid(3), date_end=DAY))

    def test_release_identity_changes_with_revision_resolution_and_date_coverage(self) -> None:
        rows = [event("ca", -120)]
        reference = geography()
        grid = build_grid(3)
        first = build_release(rows, reference, grid, date_end=DAY)
        for changed in (
            build_release([rows[0]._replace(magnitude=4.0)], reference, grid, date_end=DAY),
            build_release(rows, reference, build_grid(4), date_end=DAY),
            build_release(rows, reference, grid, date_end=date(2024, 1, 2)),
        ):
            self.assertNotEqual(first.release_id, changed.release_id)
        with self.assertRaisesRegex(GeographyError, "duplicate Silver canonical ID"):
            build_release(rows * 2, reference, grid, date_end=DAY)
        with self.assertRaisesRegex(GeographyError, "outside the release calendar"):
            build_release(rows, reference, grid, date_end=date(2023, 12, 31))

    def test_reference_bytes_are_checked_before_parsing(self) -> None:
        with TemporaryDirectory() as directory:
            root = Path(directory)
            (root / COUNTY_FILE).write_bytes(b"synthetic corrupt archive")
            with self.assertRaisesRegex(GeographyError, "archive hash mismatch"):
                load_references(root)

    def test_empty_release_still_defines_geographic_and_date_coverage(self) -> None:
        result = build_release([], geography(), build_grid(3), date_end=DAY)
        self.assertEqual(result.metadata.event_count, 0)
        self.assertEqual(result.facts, ())
        self.assertEqual(result.activity, ())
        self.assertGreater(len(result.cells), 0)
        self.assertEqual(result.dates[-1].calendar_date, DAY)

    def test_gold_writes_completion_last_and_replay_writes_nothing(self) -> None:
        spark = Mock(spec=SparkSession)
        raw = event("ca", -120)
        timestamp = int(INSTANT.timestamp() * 1_000)
        spark.sql.return_value.collect.return_value = [(*raw[:2], timestamp, timestamp, timestamp, *raw[5:])]
        with (
            patch("seismoscope_gold.delta.load_references", return_value=geography()),
            patch("seismoscope_gold.delta._missing", side_effect=[True] * 6 + [False] * 6) as missing,
        ):
            first = load_gold(spark, Path("."), catalog="workspace", date_end=DAY, resolution=3)
            writes = [
                call.kwargs["args"]["target"] for call in spark.sql.call_args_list if call.args[0].startswith("MERGE")
            ]
            self.assertEqual(
                [name.rsplit(".", 1)[-1] for name in writes],
                [
                    "dim_date",
                    "dim_h3",
                    "dim_county",
                    "fact_earthquake",
                    "regional_daily_activity",
                    "analytics_releases",
                ],
            )
            spark.sql.reset_mock()
            missing.side_effect = [False] * 6
            self.assertEqual(first, load_gold(spark, Path("."), catalog="workspace", date_end=DAY, resolution=3))
            self.assertFalse(any(call.args[0].startswith("MERGE") for call in spark.sql.call_args_list))
            missing.side_effect = [True] + [False] * 5
            with self.assertRaisesRegex(GeographyError, "published Gold release is missing rows"):
                load_gold(spark, Path("."), catalog="workspace", date_end=DAY, resolution=3)
