"""Synthetic checks of development-only scoring and calibration gates."""

from __future__ import annotations

import json
import math
import unittest
from dataclasses import asdict
from datetime import UTC, datetime, timedelta, timezone
from typing import cast

from forecasting.evaluation import GatePolicy, ScoredRow, evaluate

ISSUE = datetime(2019, 1, 1, tzinfo=UTC)


class EvaluationTests(unittest.TestCase):
    def test_rows_reject_non_utc_invalid_probabilities_and_nonbinary_outcomes(self) -> None:
        for row in (
            (ISSUE.replace(tzinfo=None), 0.1, 0.2, 1),
            (ISSUE.astimezone(timezone(timedelta(hours=1))), 0.1, 0.2, 1),
            (ISSUE, float("nan"), 0.2, 1),
            (ISSUE, 0.1, float("inf"), 1),
            (ISSUE, -0.1, 0.2, 1),
            (ISSUE, 0.1, 1.1, 1),
            (ISSUE, 0.2, 0.1, 1),
            (ISSUE, 0.1, 0.2, 2),
            (ISSUE, 0.1, 0.2, True),
            (ISSUE, 0.1, 0.2, cast(int, 1.0)),
        ):
            when, probability, upper, observed = row
            with self.subTest(row=row), self.assertRaises(ValueError):
                ScoredRow(when, "cell", probability, upper, observed)

    def test_known_scores_use_unclipped_brier_and_clipped_log_loss(self) -> None:
        rows = (
            ScoredRow(ISSUE, "positive", 0.0, 0.0, 1),
            ScoredRow(ISSUE, "negative", 1.0, 1.0, 0),
            ScoredRow(ISSUE, "unknown", 0.5, 0.5, None),
        )
        result = evaluate(rows, horizon_days=7, policy=GatePolicy())
        self.assertEqual(result.brier_score, 1.0)
        self.assertAlmostEqual(result.log_loss or 0.0, -math.log(0.000001))
        self.assertEqual((result.known_positives, result.known_negatives, result.unknown_outcomes), (1, 1, 1))
        self.assertEqual(result.prevalence_bounds.lower, 1 / 3)
        self.assertEqual(result.prevalence_bounds.upper, 2 / 3)
        self.assertEqual(result.observed_expected_ratio, 1.0)
        self.assertEqual(result.normalized_reliability, 2.0)
        self.assertFalse(result.passed)

    def test_score_and_calibration_sensitivity_include_unknown_outcomes_and_rate_intervals(self) -> None:
        rows = (
            ScoredRow(ISSUE, "positive", 0.2, 0.24, 1),
            ScoredRow(ISSUE, "negative", 0.3, 0.4, 0),
            ScoredRow(ISSUE, "unknown", 0.5, 0.6, None),
        )
        result = evaluate(rows, horizon_days=7, policy=GatePolicy())
        self.assertAlmostEqual(result.observed_expected_bounds.lower or 0.0, 1 / 1.24)
        self.assertAlmostEqual(result.observed_expected_bounds.upper or 0.0, 2.0)
        self.assertAlmostEqual(result.normalized_reliability_upper or 0.0, 1.8)
        self.assertAlmostEqual(result.brier_bounds.lower or 0.0, (0.76**2 + 0.3**2 + 0.4**2) / 3)
        self.assertAlmostEqual(result.brier_bounds.upper or 0.0, (0.8**2 + 0.4**2 + 0.6**2) / 3)
        self.assertAlmostEqual(result.log_loss_bounds.lower or 0.0, -(math.log(0.24 * 0.7 * 0.6)) / 3)
        self.assertAlmostEqual(result.log_loss_bounds.upper or 0.0, -(math.log(0.2 * 0.6 * 0.4)) / 3)

    def test_reliability_sensitivity_is_undefined_when_a_probability_can_change_bands(self) -> None:
        rows = [ScoredRow(ISSUE, "cell", 0.04, 0.05, 1)]
        result = evaluate(rows, horizon_days=7, policy=GatePolicy())
        self.assertAlmostEqual(result.normalized_reliability or 0.0, 0.96)
        self.assertIsNone(result.normalized_reliability_upper)
        self.assertIn("reliability_interval_unsupported", result.reasons)

    def test_empty_or_all_unknown_inputs_leave_point_scores_null(self) -> None:
        for rows in ([], [ScoredRow(ISSUE, "cell", 0.4, 0.4, None)]):
            result = evaluate(rows, horizon_days=7, policy=GatePolicy())
            with self.subTest(rows=rows):
                self.assertIsNone(result.brier_score)
                self.assertIsNone(result.log_loss)
                self.assertIsNone(result.observed_expected_ratio)
                self.assertIsNone(result.normalized_reliability)
                self.assertFalse(result.passed)
                json.dumps(asdict(result), allow_nan=False)

    def test_temporal_resampling_keeps_same_day_cells_together(self) -> None:
        # Every day has one positive, both cells have both classes, and each predicted
        # probability is 0.5. Spatially independent resamples disturb that balance.
        rows = [
            ScoredRow(ISSUE + timedelta(days=day), cell, 0.5, 0.5, (day // 30 + offset) % 2)
            for day in range(40 * 30)
            for offset, cell in enumerate(("a", "b"))
        ]
        policy = GatePolicy(bootstrap_resamples=60)
        result = evaluate(rows, horizon_days=30, policy=policy)
        self.assertTrue(result.passed, result.reasons)
        self.assertEqual((result.blocks.block_days, result.blocks.block_count), (30, 40))
        self.assertEqual((result.doubled_blocks.block_days, result.doubled_blocks.block_count), (60, 20))
        self.assertEqual(result.blocks.observed_expected_interval.lower, 1.0)
        self.assertEqual(result.blocks.observed_expected_interval.upper, 1.0)
        self.assertEqual(result.doubled_blocks.normalized_reliability_upper, 0.0)
        self.assertEqual(evaluate(reversed(rows), horizon_days=30, policy=policy), result)

    def test_partial_last_block_and_sparse_cells_do_not_meet_support_floors(self) -> None:
        rows = [ScoredRow(ISSUE + timedelta(days=day), "both", 0.5, 0.5, day % 2) for day in range(19 * 28 + 1)]
        rows.append(ScoredRow(ISSUE, "positive-only", 0.5, 0.5, 1))
        result = evaluate(rows, horizon_days=7, policy=GatePolicy(bootstrap_resamples=10))
        self.assertEqual((result.blocks.block_days, result.blocks.block_count), (28, 19))
        self.assertIn("insufficient_temporal_blocks", result.reasons)
        self.assertIn("insufficient_cell_classes", result.reasons)
        self.assertFalse(result.passed)

    def test_bad_calibration_fails_gates_despite_adequate_class_and_block_counts(self) -> None:
        rows = [ScoredRow(ISSUE + timedelta(days=day), "cell", 0.25, 0.25, day % 2) for day in range(40 * 28)]
        result = evaluate(rows, horizon_days=7, policy=GatePolicy(bootstrap_resamples=20))
        self.assertEqual(result.observed_expected_ratio, 2.0)
        self.assertEqual(result.normalized_reliability, 0.5)
        self.assertIn("observed_expected_point_outside_gate", result.reasons)
        self.assertIn("reliability_point_outside_gate", result.reasons)
        self.assertFalse(result.passed)

    def test_sparse_dates_cannot_fill_the_temporal_block_floor(self) -> None:
        rows = [ScoredRow(ISSUE + timedelta(days=day * 28), "cell", 0.5, 0.5, day % 2) for day in range(21)]
        result = evaluate(rows, horizon_days=7, policy=GatePolicy(bootstrap_resamples=10))
        self.assertEqual(result.blocks.sampled_block_count, 21)
        self.assertEqual(result.blocks.block_count, 0)
        self.assertIn("insufficient_temporal_blocks", result.reasons)

    def test_doubled_block_sensitivity_can_fail_an_apparently_calibrated_target(self) -> None:
        rows = [ScoredRow(ISSUE + timedelta(days=day), "cell", 0.5, 0.5, int(day < 20 * 28)) for day in range(40 * 28)]
        policy = GatePolicy(bootstrap_resamples=1500)
        result = evaluate(rows, horizon_days=7, policy=policy)
        self.assertEqual(result.observed_expected_ratio, 1.0)
        self.assertNotIn("primary_observed_expected_block_interval_outside_gate", result.reasons)
        self.assertIn("doubled_observed_expected_block_interval_outside_gate", result.reasons)
        self.assertEqual(evaluate(rows, horizon_days=7, policy=policy), result)

    def test_rate_interval_can_fail_a_target_with_a_calibrated_point_estimate(self) -> None:
        rows = [ScoredRow(ISSUE + timedelta(days=day), "cell", 0.5, 0.65, day % 2) for day in range(40 * 28)]
        result = evaluate(rows, horizon_days=7, policy=GatePolicy(bootstrap_resamples=20))
        self.assertEqual(result.observed_expected_ratio, 1.0)
        self.assertEqual(result.normalized_reliability, 0.0)
        self.assertIn("observed_expected_bounds_outside_gate", result.reasons)
        self.assertIn("reliability_bounds_outside_gate", result.reasons)
        self.assertFalse(result.passed)

    def test_duplicate_daily_cell_rows_are_rejected(self) -> None:
        first = ScoredRow(ISSUE, "cell", 0.5, 0.5, 1)
        duplicate = ScoredRow(ISSUE + timedelta(hours=1), "cell", 0.5, 0.5, 0)
        with self.assertRaises(ValueError):
            evaluate([first, duplicate], horizon_days=7, policy=GatePolicy())
