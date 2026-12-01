"""Development study checks with deterministic synthetic inputs."""

from __future__ import annotations

import unittest
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

from ingestion.backfill import extract_backfill, start_backfill
from ingestion.clients.usgs import USGSClient
from ingestion.config import IngestionConfig
from ingestion.manifests import ManifestStore
from ingestion.storage.local import LocalStorage
from seismoscope_eda.profile import build_report
from seismoscope_eda.study import build_study, fit_tail, label_counts
from seismoscope_eda.windows import DEVELOPMENT_SPLITS, VALIDATION_FOLDS, IssuePlan, Span
from tests.data_quality.test_gold import geography
from tests.ingestion.test_incremental import RevisionCatalog, event


def instant(day: int) -> datetime:
    return datetime(2019, 1, day, tzinfo=UTC)


class DevelopmentStudyTests(unittest.TestCase):
    def test_warmup_and_thinning_use_contiguous_coverage_and_purge_boundary(self) -> None:
        validation = DEVELOPMENT_SPLITS[1]
        coverage = (Span(datetime(2018, 1, 1, tzinfo=UTC), instant(22)),)
        plan = IssuePlan.build(coverage, validation, 7, warmup_days=365, stride=7)
        self.assertEqual(plan.eligible, 2)
        self.assertEqual(plan.count([instant(1), instant(8)]).positive, 1)
        self.assertEqual(plan.count([instant(22)]).positive, 0)
        shortened = (Span(datetime(2018, 1, 2, tzinfo=UTC), instant(22)),)
        self.assertEqual(IssuePlan.build(shortened, validation, 7, warmup_days=365, stride=7).eligible, 1)
        fold = VALIDATION_FOLDS[0]
        extended = (Span(datetime(2018, 1, 1, tzinfo=UTC), datetime(2021, 1, 1, tzinfo=UTC)),)
        self.assertEqual(IssuePlan.build(extended, fold, 7, warmup_days=365, stride=7).eligible, 52)
        self.assertEqual(IssuePlan.build(extended, fold, 7, stride=7).count([fold.end]).positive, 0)

    def test_unknown_magnitude_only_makes_otherwise_negative_windows_unknown(self) -> None:
        coverage = (Span(instant(1), instant(24)),)
        plan = IssuePlan.build(coverage, DEVELOPMENT_SPLITS[1], 7, stride=7)
        labels = label_counts(plan, [instant(8)], [instant(8), instant(15)])
        self.assertEqual((labels.positive, labels.negative, labels.unknown), (1, 1, 1))

    def test_fit_uses_small_and_negative_magnitudes_and_reports_uncertain_tails(self) -> None:
        magnitudes = [(-1 + index) / 10 for index in range(12) for _ in range(round(120 * 0.8**index))]
        result = fit_tail([*magnitudes, None])
        self.assertEqual(result.missing, 1)
        self.assertEqual(result.max_curvature, -0.1)
        self.assertEqual(result.first_r90, -0.1)
        self.assertEqual(result.fits[0].events, len(magnitudes))
        self.assertIsNone(fit_tail([0.1] * 150).first_r90)

    def test_shards_keep_cross_manifest_revisions_and_conflicts_together(self) -> None:
        with TemporaryDirectory() as tmp:
            work = Path(tmp)
            storage = LocalStorage(work / "snapshot")
            config = IngestionConfig()
            now = instant(24)
            runs = ManifestStore(storage, clock=lambda: now)

            def commit(rows: list[dict[str, Any]]) -> str:
                batch = start_backfill(
                    runs, config, started_at=now, start=instant(1), end=now, code_version="synthetic-study"
                )
                extract_backfill(
                    runs, USGSClient(RevisionCatalog(rows), config=config), config, batch, deadline=float("inf")
                )
                return batch

            occurred, first, second = (int(instant(day).timestamp() * 1000) for day in (7, 8, 9))
            left = commit([event("changed", occurred, first, 1.0), event("tied", occurred, first, 4.0)])
            right = commit([event("changed", occurred, second, -0.1), event("tied", occurred, first, 4.1)])
            reference = geography()
            study = build_study(storage, [left, right, left], reference, work)
            standard = build_report(storage, [left, right], reference)

        self.assertEqual(study.catalog["active_events"], standard.catalog["current_events"])
        self.assertEqual(study.catalog["history_versions"], standard.catalog["history_versions"])
        self.assertEqual(study.rejections_by_reason, standard.catalog["rejections_by_reason"])
        self.assertEqual(study.magnitude_bins, standard.magnitude_bins)
        self.assertEqual(study.magnitude_bins, {"<0": 1})
        self.assertFalse(study.full_development_coverage)
        self.assertIsNone(study.candidate_resolution)
