"""Poisson baseline with an area-weighted prior fitted on eligible training exposure."""

from __future__ import annotations

import math
from collections.abc import Iterable
from dataclasses import dataclass


@dataclass(frozen=True)
class TrainingCell:
    """Clipped cell area, eligible training days, and event counts for one threshold."""

    cell_id: str
    area_km2: float
    exposure_days: float
    known_events: int
    unknown_events: int = 0

    def __post_init__(self) -> None:
        if not isinstance(self.cell_id, str) or not self.cell_id.strip():
            raise ValueError("cell_id must be a nonempty string")
        _check_dimension(self.area_km2, "area_km2")
        _check_dimension(self.exposure_days, "exposure_days")
        _check_count(self.known_events, "known_events")
        _check_count(self.unknown_events, "unknown_events")
        if (self.area_km2 == 0 or self.exposure_days == 0) and (self.known_events or self.unknown_events):
            raise ValueError("training events require positive cell area and exposure")


@dataclass(frozen=True)
class Rate:
    """Daily event rates with unknown magnitudes excluded and included, respectively."""

    lower: float
    upper: float

    def __post_init__(self) -> None:
        _check_dimension(self.lower, "lower rate")
        _check_dimension(self.upper, "upper rate")
        if self.lower > self.upper:
            raise ValueError("lower rate cannot exceed upper rate")

    def probabilities(self, horizon_days: int) -> tuple[float, float]:
        """Return the probability bounds for at least one event in a forecast horizon."""
        if not isinstance(horizon_days, int) or horizon_days not in (7, 30, 365):
            raise ValueError("horizon_days must be 7, 30, or 365")
        lower = -math.expm1(-float(self.lower) * horizon_days)
        upper = -math.expm1(-float(self.upper) * horizon_days)
        return lower, upper


def fit_rates(cells: Iterable[TrainingCell], *, prior_days: float) -> dict[str, Rate | None]:
    """Fit one threshold using only the caller's eligible training counts and exposure.

    The prior mean is the pooled event count divided by pooled square-kilometer-days,
    then multiplied by the clipped area of the cell. The prior contributes the
    equivalent of ``prior_days`` days to each covered cell. For the upper rate,
    assume every unknown-magnitude event qualifies in both the cell and the pool.
    Cells without positive area and exposure or positive pooled known-event
    evidence have no rate estimate.
    """
    _check_dimension(prior_days, "prior_days")
    if prior_days == 0:
        raise ValueError("prior_days must be positive")

    rates: dict[str, Rate | None] = {}
    eligible: list[TrainingCell] = []
    for cell in cells:
        if cell.cell_id in rates:
            raise ValueError("duplicate training cell_id")
        rates[cell.cell_id] = None
        if cell.area_km2 > 0 and cell.exposure_days > 0:
            eligible.append(cell)

    known_events = sum(cell.known_events for cell in eligible)
    if not known_events:
        return rates

    try:
        area_days = math.fsum(cell.area_km2 * cell.exposure_days for cell in eligible)
        _check_dimension(area_days, "pooled area exposure")
        if area_days == 0:
            return rates
        unknown_events = sum(cell.unknown_events for cell in eligible)
        pooled_lower = known_events / area_days
        pooled_upper = (known_events + unknown_events) / area_days
        for cell in eligible:
            # Scale the denominator to keep the sum of the exposure and prior finite.
            scale = max(cell.exposure_days, prior_days)
            scaled_prior = prior_days / scale
            denominator = cell.exposure_days / scale + scaled_prior
            prior_area = cell.area_km2 * (scaled_prior / denominator)
            lower = cell.known_events / scale / denominator + prior_area * pooled_lower
            upper = (cell.known_events + cell.unknown_events) / scale / denominator + prior_area * pooled_upper
            if lower != 0:
                rates[cell.cell_id] = Rate(lower, upper)
    except OverflowError as exc:
        raise ValueError("training totals exceed numeric range") from exc
    return rates


def _check_dimension(value: object, name: str) -> None:
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        try:
            if math.isfinite(value) and value >= 0:
                return
        except OverflowError:
            pass
    raise ValueError(f"{name} must be finite and nonnegative")


def _check_count(value: object, name: str) -> None:
    if not isinstance(value, int) or isinstance(value, bool) or value < 0:
        raise ValueError(f"{name} must be a nonnegative integer")
