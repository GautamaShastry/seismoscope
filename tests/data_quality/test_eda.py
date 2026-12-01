"""Development-only coverage and sample-count checks with synthetic input."""

from __future__ import annotations

import json
import unittest
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from ingestion.backfill import extract_backfill, start_backfill
from ingestion.clients.usgs import USGSClient
from ingestion.config import IngestionConfig
from ingestion.manifests import ManifestStore
from ingestion.storage.local import LocalStorage
from seismoscope_bronze.source import BronzeError, read_snapshot
from seismoscope_eda.profile import build_report
from seismoscope_eda.windows import DEVELOPMENT_SPLITS, EdaError, IssuePlan, Span, combine_coverage
from tests.data_quality.test_gold import geography
from tests.data_quality.test_silver import observation
from tests.ingestion.test_incremental import RevisionCatalog, event


def day(number: int, *, hour: int = 0) -> datetime:
    return datetime(2022, 12, number, hour, tzinfo=UTC)


class IssuePlanTests(unittest.TestCase):
    def test_prefers_inclusive_label_end_and_exclusive_issue_and_coverage_end(self) -> None:
        plan = IssuePlan.build((Span(day(1), day(11)),), DEVELOPMENT_SPLITS[1], 7)
        self.assertEqual(plan.count([day(1), day(8)]).positive, 3)
        self.assertEqual(plan.count([day(1)]).negative, 3)
        self.assertEqual(plan.count([]).eligible, 3)
        self.assertEqual(plan.count([day(11)]).positive, 0)

    def test_gaps_and_partial_days_do_not_make_zero_labels(self) -> None:
        coverage = combine_coverage((Span(day(1, hour=12), day(10)), Span(day(12), day(19))))
        plan = IssuePlan.build(coverage, DEVELOPMENT_SPLITS[1], 7)
        self.assertEqual(plan.count([]).eligible, 1)
        self.assertEqual(plan.count([day(18)]).positive, 0)
        self.assertEqual(plan.count([]).negative, 1)
        self.assertEqual(IssuePlan.build(coverage, DEVELOPMENT_SPLITS[1], 30).count([]).negative, 0)

    def test_combines_adjacent_and_overlapping_coverage_and_positive_windows(self) -> None:
        coverage = combine_coverage((Span(day(10), day(18)), Span(day(1), day(10)), Span(day(2), day(8))))
        self.assertEqual(coverage, (Span(day(1), day(18)),))
        count = IssuePlan.build(coverage, DEVELOPMENT_SPLITS[1], 7).count([day(8), day(8), day(9)])
        self.assertEqual((count.eligible, count.positive, count.negative), (10, 8, 2))

    def test_labels_never_cross_the_split_boundary(self) -> None:
        training, validation = DEVELOPMENT_SPLITS
        coverage = (Span(datetime(2018, 12, 24, tzinfo=UTC), datetime(2019, 1, 10, tzinfo=UTC)),)
        train_plan = IssuePlan.build(coverage, training, 7)
        self.assertEqual(train_plan.count([datetime(2019, 1, 1, tzinfo=UTC)]).positive, 0)
        self.assertEqual(train_plan.count([]).eligible, 1)
        self.assertEqual(IssuePlan.build(coverage, validation, 7).count([]).eligible, 2)


class EdaProfileTests(unittest.TestCase):
    def setUp(self) -> None:
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.storage = LocalStorage(Path(directory.name))

    def commit(
        self,
        start: datetime,
        end: datetime,
        *,
        magnitudes: tuple[float | None, ...] = (),
        min_magnitude: float | None = None,
    ) -> str:
        config = IngestionConfig(historical_min_magnitude=min_magnitude)
        instant = datetime(2025, 1, 1, tzinfo=UTC)
        runs = ManifestStore(self.storage, clock=lambda: instant)
        batch = start_backfill(
            runs, config, started_at=instant, start=start, end=end, code_version="synthetic-eda-fixture"
        )
        rows = [
            event(f"synthetic-dev-{index}", int(day(8).timestamp()) * 1_000, int(day(9).timestamp()) * 1_000, magnitude)
            for index, magnitude in enumerate(magnitudes)
        ]
        extract_backfill(
            runs,
            USGSClient(RevisionCatalog(rows), config=config, utcnow=lambda: instant),
            config,
            batch,
            deadline=float("inf"),
        )
        return batch

    def test_rejects_a_held_out_manifest_before_reading_any_payload(self) -> None:
        batch = self.commit(datetime(2022, 12, 1, tzinfo=UTC), datetime(2023, 2, 1, tzinfo=UTC))
        with (
            patch.object(self.storage, "read", wraps=self.storage.read) as reads,
            self.assertRaisesRegex(EdaError, "development"),
        ):
            build_report(self.storage, [batch], geography())
        self.assertEqual([call.args[0] for call in reads.call_args_list], [f"control/committed/{batch}.json"])

    def test_changed_manifest_is_rejected_before_payload_reads(self) -> None:
        batch = self.commit(day(1), day(11))
        uri = f"control/committed/{batch}.json"
        raw = self.storage.read(uri)
        with (
            patch.object(self.storage, "read", side_effect=(raw, raw + b" ")) as reads,
            self.assertRaisesRegex(BronzeError, "expected digest"),
        ):
            build_report(self.storage, [batch], geography())
        self.assertEqual([call.args[0] for call in reads.call_args_list], [uri, uri])

    def test_legacy_manifest_is_rejected_before_payload_reads(self) -> None:
        batch = self.commit(day(1), day(11), min_magnitude=2.5)
        with (
            patch.object(self.storage, "read", wraps=self.storage.read) as reads,
            self.assertRaisesRegex(EdaError, "all-magnitude earthquake study scope"),
        ):
            build_report(self.storage, [batch], geography())
        self.assertEqual([call.args[0] for call in reads.call_args_list], [f"control/committed/{batch}.json"])

    def test_observation_at_exclusive_manifest_end_is_rejected_before_projection(self) -> None:
        end = datetime(2023, 1, 1, tzinfo=UTC)
        batch = self.commit(day(1), end)
        snapshot = read_snapshot(self.storage, f"control/committed/{batch}.json")
        row = observation("synthetic-boundary", "nc1", 1, 1)
        payload = json.loads(row.raw_feature)
        payload["properties"]["time"] = int(end.timestamp()) * 1_000
        row = row._replace(raw_feature=json.dumps(payload))
        with (
            patch("seismoscope_eda.profile.read_snapshot", return_value=snapshot._replace(observations=(row,))),
            self.assertRaisesRegex(EdaError, "outside its verified development manifest"),
        ):
            build_report(self.storage, [batch], geography())

    def test_reports_all_candidate_cells_and_scope_with_an_empty_verified_month(self) -> None:
        batch = self.commit(day(1), datetime(2023, 1, 1, tzinfo=UTC))
        reports = build_report(self.storage, [batch], geography())
        self.assertEqual(reports.catalog["current_events"], 0)
        self.assertEqual(reports.months[0].full_days_fetched, 31)
        self.assertEqual([item.resolution for item in reports.candidates], [3, 4, 5])
        self.assertEqual(len({item.silver_sha256 for item in reports.candidates}), 1)
        self.assertIsNone(reports.selected_resolution)
        for item in reports.candidates:
            counts = next(
                group for group in item.samples if (group.split, group.horizon, group.threshold) == ("validation", 7, 4)
            )
            self.assertEqual(len(counts.cells), item.eligible_cells)
            self.assertEqual(
                (counts.eligible_issue_days, counts.positive, counts.negative), (24, 0, 24 * item.eligible_cells)
            )
            long_horizon = next(
                group
                for group in item.samples
                if (group.split, group.horizon, group.threshold) == ("validation", 365, 5)
            )
            self.assertEqual(long_horizon.negative, 0)

    def test_replays_and_both_thresholds_use_the_same_active_event(self) -> None:
        batch = self.commit(day(1), day(11), magnitudes=(4.5,))
        report = build_report(self.storage, (batch, batch), geography())
        self.assertEqual(report.catalog["current_events"], 1)
        self.assertEqual(report.magnitude_bins, {"[4,5)": 1})
        candidate = report.candidates[0]
        self.assertEqual(sum(candidate.events_by_cell.values()), 1)
        samples = {row.threshold: row for row in candidate.samples if row.split == "validation" and row.horizon == 7}
        self.assertEqual(samples[4].positive, 3)
        self.assertEqual(samples[5].positive, 0)
        self.assertEqual(samples[4].negative, 3 * candidate.eligible_cells - 3)

    def test_profiles_small_negative_and_missing_magnitudes(self) -> None:
        batch = self.commit(day(1), day(11), magnitudes=(-0.3, 0.0, 1.0, 2.0, 2.5, None))
        report = build_report(self.storage, [batch], geography())
        self.assertIsNone(report.catalog["acquisition_min_magnitude"])
        self.assertIsNone(report.catalog["completeness_magnitude"])
        self.assertEqual(report.catalog["current_events"], 6)
        self.assertEqual(report.catalog["unresolved_label_inputs"], 1)
        self.assertEqual(
            report.magnitude_bins, {"<0": 1, "[0,1)": 1, "[1,2)": 1, "[2,2.5)": 1, "[2.5,3)": 1, "missing": 1}
        )
