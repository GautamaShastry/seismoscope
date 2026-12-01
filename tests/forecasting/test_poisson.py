"""Synthetic training and probability cases for the Poisson baseline."""

import math
import unittest
from typing import cast

from forecasting.models.poisson import Rate, TrainingCell, fit_rates


class PoissonRateTests(unittest.TestCase):
    def test_smoothing_uses_area_time_exposure_and_counts_unknown_events(self) -> None:
        cells = (
            TrainingCell("small", area_km2=2, exposure_days=5, known_events=2, unknown_events=3),
            TrainingCell("large", area_km2=4, exposure_days=10, known_events=0),
        )

        rates = fit_rates(iter(cells), prior_days=5)

        small, large = rates["small"], rates["large"]
        self.assertIsNotNone(small)
        self.assertIsNotNone(large)
        assert small is not None and large is not None
        # Pooled totals are 2/50 and 5/50 events per square-kilometer-day.
        self.assertAlmostEqual(small.lower, 0.24)
        self.assertAlmostEqual(small.upper, 0.6)
        self.assertAlmostEqual(large.lower, 4 / 75)
        self.assertAlmostEqual(large.upper, 2 / 15)

    def test_no_known_events_leave_all_cells_unsupported(self) -> None:
        cells = [
            TrainingCell("empty", area_km2=1, exposure_days=1, known_events=0),
            TrainingCell("uncertain", area_km2=1, exposure_days=1, known_events=0, unknown_events=1),
        ]

        self.assertEqual(fit_rates(cells, prior_days=365), {"empty": None, "uncertain": None})

    def test_zero_area_or_zero_exposure_leave_cell_unsupported(self) -> None:
        cells = [
            TrainingCell("covered", area_km2=1, exposure_days=2, known_events=1),
            TrainingCell("uncovered", area_km2=1, exposure_days=0, known_events=0),
            TrainingCell("outside", area_km2=0, exposure_days=3, known_events=0),
        ]

        self.assertEqual(
            fit_rates(cells, prior_days=365),
            {"covered": Rate(0.5, 0.5), "uncovered": None, "outside": None},
        )

    def test_empty_training_input(self) -> None:
        self.assertEqual(fit_rates([], prior_days=365), {})

    def test_duplicate_cell_ids_are_rejected(self) -> None:
        duplicate = TrainingCell("same", area_km2=1, exposure_days=1, known_events=1)

        with self.assertRaises(ValueError):
            fit_rates([duplicate, duplicate], prior_days=365)

    def test_invalid_training_cells_are_rejected(self) -> None:
        inputs = (
            ("", 1, 1, 1, 0),
            ("cell", -1, 1, 1, 0),
            ("cell", float("nan"), 1, 1, 0),
            ("cell", True, 1, 1, 0),
            ("cell", 1, -1, 1, 0),
            ("cell", 1, float("inf"), 1, 0),
            ("cell", 1, 1, True, 0),
            ("cell", 1, 1, -1, 0),
            ("cell", 1, 1, 1, -1),
            ("cell", 1, 1, 1, cast(int, 1.5)),
            ("cell", 0, 1, 1, 0),
            ("cell", 1, 0, 0, 1),
        )

        for cell_id, area, exposure, known, unknown in inputs:
            with self.subTest(inputs=(cell_id, area, exposure, known, unknown)), self.assertRaises(ValueError):
                fit_rates([TrainingCell(cell_id, area, exposure, known, unknown)], prior_days=365)

    def test_invalid_prior_days_are_rejected(self) -> None:
        for prior_days in (0, -1, True, float("inf"), float("nan")):
            with self.subTest(prior_days=prior_days), self.assertRaises(ValueError):
                fit_rates([], prior_days=prior_days)

    def test_large_prior_and_exposure_preserve_positive_rate(self) -> None:
        rate = fit_rates([TrainingCell("cell", 1, 1.2e308, 1)], prior_days=1.2e308)["cell"]

        assert rate is not None
        self.assertAlmostEqual(rate.lower / 8.333333333333333e-309, 1)

    def test_probability_matches_poisson_formula_and_increases_with_horizon(self) -> None:
        rate = Rate(math.log(2) / 7, math.log(4) / 7)

        lower, upper = rate.probabilities(7)
        self.assertAlmostEqual(lower, 0.5)
        self.assertAlmostEqual(upper, 0.75)
        self.assertLess(rate.probabilities(7), rate.probabilities(30))
        self.assertLess(rate.probabilities(30), rate.probabilities(365))

    def test_probabilities_remain_bounded_and_precise_at_extreme_rates(self) -> None:
        lower, upper = Rate(1e-25, 1e308).probabilities(365)

        self.assertAlmostEqual(lower / 3.65e-23, 1)
        self.assertEqual(upper, 1)
        self.assertEqual(Rate(0, 0).probabilities(7), (0, 0))

    def test_large_integer_rates_are_supported_as_numeric_values(self) -> None:
        self.assertEqual(Rate(10**308, 10**308).probabilities(365), (1, 1))

    def test_invalid_rate_bounds_are_rejected(self) -> None:
        for lower, upper in ((-1, 1), (1, 0), (1, float("inf")), (float("nan"), 1), (True, 1)):
            with self.subTest(lower=lower, upper=upper), self.assertRaises(ValueError):
                Rate(lower, upper)

    def test_invalid_horizons_are_rejected(self) -> None:
        for horizon in (0, -1, 1, True, cast(int, 7.0)):
            with self.subTest(horizon=horizon), self.assertRaises(ValueError):
                Rate(1, 1).probabilities(horizon)
