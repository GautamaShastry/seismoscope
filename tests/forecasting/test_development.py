"""Synthetic rolling-origin integration tests."""

from datetime import UTC, datetime
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase

from forecasting.development import CellSeries, evaluate_catalog, run_development
from forecasting.evaluation import GatePolicy
from forecasting.features import Event, Timeline
from seismoscope_eda.windows import DEVELOPMENT_SPLITS, Span


def day(year: int, month: int = 1, date: int = 1) -> datetime:
    return datetime(year, month, date, tzinfo=UTC)


class DevelopmentTests(TestCase):
    def test_rolls_training_origins_and_purges_fold_boundaries(self) -> None:
        cells = {
            "screened": CellSeries(
                2.0,
                Timeline([Event(day(2019), 4.0, 5.0), Event(day(2019, 1, 10), None, 4.0)]),
            ),
            "pool-only": CellSeries(1.0, Timeline([Event(day(2018), 5.0, 1.0)])),
        }
        coverage = (Span(day(2000), day(2023)),)
        results = run_development(cells, coverage, {(4, 7): ("screened",)}, policy=GatePolicy(bootstrap_resamples=2))
        result = results[0]
        self.assertEqual(result.folds[0].pooled_known_events, 1)
        self.assertEqual(result.folds[1].pooled_known_events, 2)
        self.assertEqual(result.folds[1].pooled_unknown_events, 1)
        self.assertEqual(result.folds[0].issue_dates, 358)
        self.assertEqual(result.folds[1].issue_dates, 359)
        self.assertIsNotNone(result.evaluation)
        self.assertGreater(result.features[0].ambiguous_windows, 0)
        self.assertIsNone(result.probability)
        self.assertEqual(results[-1].reasons, ("no_screened_cells",))

    def test_rejects_coverage_in_the_holdout(self) -> None:
        with self.assertRaisesRegex(ValueError, "development"):
            run_development({}, (Span(DEVELOPMENT_SPLITS[0].start, day(2023, 1, 2)),), {})

    def test_mismatched_input_checksum_preserves_existing_output(self) -> None:
        with TemporaryDirectory() as temporary:
            root = Path(temporary)
            catalog, study, output = (root / name for name in ("catalog.json", "study.json", "output.json"))
            catalog.write_bytes(b"{}")
            study.write_bytes(b"{}")
            output.write_bytes(b"prior result")
            study_digest = sha256(b"{}").hexdigest()
            with self.assertRaisesRegex(ValueError, "EDA study checksum mismatch"):
                evaluate_catalog(catalog, study_digest, study, "0" * 64, root, output)
            with self.assertRaisesRegex(ValueError, "prepared catalog checksum mismatch"):
                evaluate_catalog(catalog, "0" * 64, study, study_digest, root, output)
            self.assertEqual(output.read_bytes(), b"prior result")

    def test_keeps_unsupported_folds_visible(self) -> None:
        cells = {"cell": CellSeries(1.0, Timeline([Event(day(2019, 6, 1), 4.0, 1.0)]))}
        result = run_development(
            cells, (Span(day(2000), day(2023)),), {(4, 7): ("cell",)}, policy=GatePolicy(bootstrap_resamples=2)
        )[0]
        self.assertEqual(result.folds[0].missing_rate_rows, 358)
        self.assertEqual(result.reasons, ("missing_training_rate",))
        self.assertIsNone(result.evaluation)
