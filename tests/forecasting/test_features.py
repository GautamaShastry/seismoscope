"""Synthetic coverage for retrospective feature and outcome cutoffs."""

from __future__ import annotations

import unittest
from datetime import UTC, datetime, timedelta

from forecasting.features import Event, Timeline, issue_dates
from seismoscope_eda.windows import VALIDATION_FOLDS, IssuePlan, Span

ISSUE = datetime(2019, 1, 8, tzinfo=UTC)


class FeatureTests(unittest.TestCase):
    def test_cutoff_splits_past_features_from_future_labels(self) -> None:
        timeline = Timeline(
            [
                Event(ISSUE + timedelta(days=7), 4.0, 9),
                Event(ISSUE - timedelta(days=7), 3.0, 2),
                Event(ISSUE, 5.0, 20),
                Event(ISSUE - timedelta(days=1), 4.0, 6),
                Event(ISSUE - timedelta(days=2), None, 8),
                Event(ISSUE + timedelta(days=7, milliseconds=1), 5.0, 20),
            ]
        )
        features = timeline.features(ISSUE, lookback_days=7, threshold=3.0)
        self.assertEqual((features.events, features.unknown_magnitudes), (2, 1))
        self.assertEqual((features.max_magnitude, features.mean_depth_km, features.days_since_event), (4.0, 4.0, 1.0))
        self.assertEqual(timeline.outcome(ISSUE, horizon_days=7, threshold=4), 1)
        self.assertEqual(timeline.outcome(ISSUE, horizon_days=7, threshold=5), 0)
        self.assertEqual(timeline.training_counts(ISSUE - timedelta(days=7), ISSUE, threshold=4), (1, 1))

    def test_missing_future_magnitude_cannot_make_a_known_positive_unknown(self) -> None:
        unknown = Event(ISSUE + timedelta(days=1), None, 8)
        known = Event(ISSUE + timedelta(days=2), 4.0, 1)
        self.assertIsNone(Timeline([unknown]).outcome(ISSUE, horizon_days=7, threshold=4))
        self.assertEqual(Timeline([unknown, known]).outcome(ISSUE, horizon_days=7, threshold=4), 1)
        empty = Timeline([]).features(ISSUE, lookback_days=7, threshold=3)
        self.assertEqual(
            (empty.events, empty.max_magnitude, empty.mean_depth_km, empty.days_since_event), (0, None, None, None)
        )

    def test_daily_issues_require_contiguous_warmup_and_purge_fold_boundary(self) -> None:
        fold = VALIDATION_FOLDS[0]
        coverage = (
            Span(fold.start - timedelta(days=365), fold.end - timedelta(days=14)),
            Span(fold.end - timedelta(days=7), fold.end),
        )
        dates = tuple(issue_dates(IssuePlan.build(coverage, fold, 7, warmup_days=365)))
        self.assertEqual(dates[0], fold.start)
        self.assertEqual(dates[-1] + timedelta(days=8), coverage[0].end)
