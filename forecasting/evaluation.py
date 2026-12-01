"""Development scoring under the draft EDA-001 protocol."""

from __future__ import annotations

import math
import random
from bisect import bisect_right
from collections import Counter
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta

from seismoscope_eda.windows import HORIZONS

_BAND_EDGES = (0.01, 0.05, 0.10, 0.25, 0.50)
_LOG_FLOOR = 0.000001


@dataclass(frozen=True, slots=True)
class ScoredRow:
    """The lower and upper fitted probabilities for one cell and UTC issue day."""

    issue_at: datetime
    cell_id: str
    probability: float
    upper_probability: float
    outcome: int | None

    def __post_init__(self) -> None:
        if self.issue_at.utcoffset() != timedelta(0):
            raise ValueError("scored issue timestamps must be UTC")
        if not self.cell_id.strip():
            raise ValueError("scored rows require a cell ID")
        if not 0 <= self.probability <= self.upper_probability <= 1:
            raise ValueError("scored probabilities must be finite, ordered, and in [0, 1]")
        if self.outcome is not None and (type(self.outcome) is not int or self.outcome not in (0, 1)):
            raise ValueError("scored outcomes must be 0, 1, or None")


@dataclass(frozen=True, slots=True)
class GatePolicy:
    """Configurable development thresholds. Defaults reproduce the draft proposal."""

    minimum_blocks: int = 20
    minimum_per_class: int = 5
    bootstrap_resamples: int = 2000
    bootstrap_seed: int = 2026
    ratio_point_min: float = 0.80
    ratio_point_max: float = 1.25
    ratio_interval_min: float = 2 / 3
    ratio_interval_max: float = 1.50
    reliability_point_max: float = 0.25
    reliability_interval_max: float = 0.50

    def __post_init__(self) -> None:
        if self.minimum_blocks < 2 or self.minimum_per_class < 1 or self.bootstrap_resamples < 1:
            raise ValueError("invalid evaluation sample size")
        if not (
            0 < self.ratio_interval_min <= self.ratio_point_min <= 1 <= self.ratio_point_max <= self.ratio_interval_max
            and math.isfinite(self.ratio_interval_max)
            and 0 <= self.reliability_point_max <= self.reliability_interval_max
            and math.isfinite(self.reliability_interval_max)
        ):
            raise ValueError("invalid calibration thresholds")


@dataclass(frozen=True, slots=True)
class Bounds:
    lower: float | None = None
    upper: float | None = None


@dataclass(frozen=True, slots=True)
class BlockEvaluation:
    block_days: int
    block_count: int
    sampled_block_count: int
    brier_interval: Bounds
    log_loss_interval: Bounds
    observed_expected_interval: Bounds
    normalized_reliability_upper: float | None


@dataclass(frozen=True, slots=True)
class Evaluation:
    row_count: int
    known_positives: int
    known_negatives: int
    unknown_outcomes: int
    prevalence_bounds: Bounds
    brier_score: float | None
    brier_bounds: Bounds
    log_loss: float | None
    log_loss_bounds: Bounds
    observed_expected_ratio: float | None
    observed_expected_bounds: Bounds
    normalized_reliability: float | None
    normalized_reliability_upper: float | None
    blocks: BlockEvaluation
    doubled_blocks: BlockEvaluation
    passed: bool
    reasons: tuple[str, ...]


@dataclass(slots=True)
class _BandTotals:
    positive: int = 0
    unknown: int = 0
    known_expected: float = 0.0
    expected_low: float = 0.0
    expected_high: float = 0.0

    def merge(self, other: _BandTotals, weight: int) -> None:
        self.positive += weight * other.positive
        self.unknown += weight * other.unknown
        self.known_expected += weight * other.known_expected
        self.expected_low += weight * other.expected_low
        self.expected_high += weight * other.expected_high


@dataclass(slots=True)
class _Totals:
    row_count: int = 0
    positive: int = 0
    negative: int = 0
    unknown: int = 0
    known_expected: float = 0.0
    expected_low: float = 0.0
    expected_high: float = 0.0
    brier: float = 0.0
    brier_low: float = 0.0
    brier_high: float = 0.0
    log_loss: float = 0.0
    log_loss_low: float = 0.0
    log_loss_high: float = 0.0
    crossing_bands: bool = False
    bands: list[_BandTotals] = field(default_factory=lambda: [_BandTotals() for _ in range(len(_BAND_EDGES) + 1)])

    @property
    def known(self) -> int:
        return self.positive + self.negative

    def add(self, row: ScoredRow) -> None:
        low, high = row.probability, row.upper_probability
        band_index = bisect_right(_BAND_EDGES, low)
        band = self.bands[band_index]
        self.crossing_bands |= band_index != bisect_right(_BAND_EDGES, high)
        band.expected_low += low
        band.expected_high += high
        self.row_count += 1
        self.expected_low += low
        self.expected_high += high
        if row.outcome is None:
            self.unknown += 1
            band.unknown += 1
            error_low, error_high = min(low, 1 - high), max(high, 1 - low)
        else:
            self.positive += row.outcome
            self.negative += 1 - row.outcome
            band.positive += row.outcome
            band.known_expected += low
            self.known_expected += low
            if row.outcome == 1:
                error_low, error_high = 1 - high, 1 - low
                point_error = error_high
            else:
                error_low, error_high = low, high
                point_error = error_low
            self.brier += point_error**2
            self.log_loss += _log_loss(point_error)
        self.brier_low += error_low**2
        self.brier_high += error_high**2
        self.log_loss_low += _log_loss(error_low)
        self.log_loss_high += _log_loss(error_high)

    def merge(self, other: _Totals, weight: int = 1) -> None:
        self.row_count += weight * other.row_count
        self.positive += weight * other.positive
        self.negative += weight * other.negative
        self.unknown += weight * other.unknown
        self.known_expected += weight * other.known_expected
        self.expected_low += weight * other.expected_low
        self.expected_high += weight * other.expected_high
        self.brier += weight * other.brier
        self.brier_low += weight * other.brier_low
        self.brier_high += weight * other.brier_high
        self.log_loss += weight * other.log_loss
        self.log_loss_low += weight * other.log_loss_low
        self.log_loss_high += weight * other.log_loss_high
        self.crossing_bands |= other.crossing_bands
        for band, other_band in zip(self.bands, other.bands, strict=True):
            band.merge(other_band, weight)

    def ratio_bounds(self) -> Bounds:
        return Bounds(
            _divide(self.positive, self.expected_high),
            _divide(self.positive + self.unknown, self.expected_low),
        )

    def reliability_upper(self) -> float | None:
        if self.crossing_bands or self.positive == 0:
            return None
        # Within each fixed bin the residual lies between observed low minus expected
        # high and observed high minus expected low. Divide by the lowest positive count.
        residual = math.fsum(
            max(abs(band.positive - band.expected_high), abs(band.positive + band.unknown - band.expected_low))
            for band in self.bands
        )
        return residual / self.positive


def _log_loss(error: float) -> float:
    return -math.log1p(-max(_LOG_FLOOR, min(1 - _LOG_FLOOR, error)))


def _divide(numerator: float, denominator: float) -> float | None:
    if denominator == 0:
        return None
    result = numerator / denominator
    return result if math.isfinite(result) else None


def _percentile(values: list[float], fraction: float) -> float | None:
    # Nearest-rank quantiles allow a nonfinite endpoint to remain unsupported.
    ordered = sorted(values)
    value = ordered[math.ceil(fraction * len(ordered)) - 1]
    return value if math.isfinite(value) else None


def _interval(values: list[float]) -> Bounds:
    return Bounds(_percentile(values, 0.025), _percentile(values, 0.975))


def _block_evaluation(days: dict[int, _Totals], block_days: int, policy: GatePolicy) -> BlockEvaluation:
    if not days:
        return BlockEvaluation(block_days, 0, 0, Bounds(), Bounds(), Bounds(), None)
    first_day = min(days)
    blocks: dict[int, _Totals] = {}
    issue_days: Counter[int] = Counter()
    for day, summary in days.items():
        index = (day - first_day) // block_days
        issue_days[index] += 1
        if index not in blocks:
            blocks[index] = _Totals()
        blocks[index].merge(summary)
    supported_count = sum(issue_days[index] == block_days and summary.known > 0 for index, summary in blocks.items())
    brier: list[float] = []
    log_loss: list[float] = []
    ratio_low: list[float] = []
    ratio_high: list[float] = []
    reliability_high: list[float] = []
    if supported_count < 2:
        return BlockEvaluation(block_days, supported_count, len(blocks), Bounds(), Bounds(), Bounds(), None)
    rng = random.Random(policy.bootstrap_seed)
    block_ids = tuple(blocks)
    for _ in range(policy.bootstrap_resamples):
        sampled = _Totals()
        for index, weight in Counter(rng.choices(block_ids, k=len(block_ids))).items():
            sampled.merge(blocks[index], weight)
        brier.append(sampled.brier / sampled.known if sampled.known else math.inf)
        log_loss.append(sampled.log_loss / sampled.known if sampled.known else math.inf)
        ratio = sampled.ratio_bounds()
        ratio_low.append(ratio.lower if ratio.lower is not None else -math.inf)
        ratio_high.append(ratio.upper if ratio.upper is not None else math.inf)
        upper = sampled.reliability_upper()
        reliability_high.append(upper if upper is not None else math.inf)
    return BlockEvaluation(
        block_days,
        supported_count,
        len(blocks),
        _interval(brier),
        _interval(log_loss),
        Bounds(_percentile(ratio_low, 0.025), _percentile(ratio_high, 0.975)),
        _percentile(reliability_high, 0.975),
    )


def _within(bounds: Bounds, lower: float, upper: float) -> bool:
    return bounds.lower is not None and bounds.upper is not None and lower <= bounds.lower <= bounds.upper <= upper


def _gate_reasons(
    classes: dict[str, Counter[int]],
    ratio_point: float | None,
    ratio_bounds: Bounds,
    reliability_point: float | None,
    reliability_upper: float | None,
    blocks: Sequence[BlockEvaluation],
    policy: GatePolicy,
) -> tuple[str, ...]:
    reasons: list[str] = []
    if not classes:
        reasons.append("no_scored_rows")
    if any(min(counts[0], counts[1]) < policy.minimum_per_class for counts in classes.values()):
        reasons.append("insufficient_cell_classes")
    if blocks[0].block_count < policy.minimum_blocks:
        reasons.append("insufficient_temporal_blocks")
    if ratio_point is None or not policy.ratio_point_min <= ratio_point <= policy.ratio_point_max:
        reasons.append("observed_expected_point_outside_gate")
    if not _within(ratio_bounds, policy.ratio_point_min, policy.ratio_point_max):
        reasons.append("observed_expected_bounds_outside_gate")
    if reliability_point is None or reliability_point > policy.reliability_point_max:
        reasons.append("reliability_point_outside_gate")
    if reliability_upper is None:
        reasons.append("reliability_interval_unsupported")
    elif reliability_upper > policy.reliability_point_max:
        reasons.append("reliability_bounds_outside_gate")
    for label, result in zip(("primary", "doubled"), blocks, strict=True):
        if not _within(result.observed_expected_interval, policy.ratio_interval_min, policy.ratio_interval_max):
            reasons.append(f"{label}_observed_expected_block_interval_outside_gate")
        upper = result.normalized_reliability_upper
        if upper is None or upper > policy.reliability_interval_max:
            reasons.append(f"{label}_reliability_block_interval_outside_gate")
    return tuple(reasons)


def evaluate(rows: Iterable[ScoredRow], *, horizon_days: int, policy: GatePolicy) -> Evaluation:
    """Score known labels and assess conservative bounds for one forecast configuration.

    The lower fitted probability supplies point scores. Sensitivity bounds include all
    outcomes and probability endpoints. Bootstrap draws resample nonempty nonoverlapping
    UTC date blocks, keeping cells and days within each sampled block together. Only
    blocks with every issue date and at least one known label count toward support.
    """
    if horizon_days not in HORIZONS:
        raise ValueError("invalid forecast horizon")
    days: dict[int, _Totals] = {}
    classes: dict[str, Counter[int]] = {}
    seen: set[tuple[int, str]] = set()
    for row in sorted(rows, key=lambda value: (value.issue_at, value.cell_id)):
        day = row.issue_at.date().toordinal()
        key = (day, row.cell_id)
        if key in seen:
            raise ValueError("duplicate scored cell on a UTC issue day")
        seen.add(key)
        if day not in days:
            days[day] = _Totals()
        days[day].add(row)
        if row.cell_id not in classes:
            classes[row.cell_id] = Counter()
        if row.outcome is not None:
            classes[row.cell_id][row.outcome] += 1

    total = _Totals()
    for summary in days.values():
        total.merge(summary)
    block_days = max(28, horizon_days)
    primary = _block_evaluation(days, block_days, policy)
    doubled = _block_evaluation(days, 2 * block_days, policy)
    ratio_point = _divide(total.positive, total.known_expected)
    ratio_bounds = total.ratio_bounds()
    reliability_point = _divide(
        math.fsum(abs(band.positive - band.known_expected) for band in total.bands), total.positive
    )
    reliability_upper = total.reliability_upper()
    reasons = _gate_reasons(
        classes, ratio_point, ratio_bounds, reliability_point, reliability_upper, (primary, doubled), policy
    )
    return Evaluation(
        row_count=total.row_count,
        known_positives=total.positive,
        known_negatives=total.negative,
        unknown_outcomes=total.unknown,
        prevalence_bounds=Bounds(
            _divide(total.positive, total.row_count), _divide(total.positive + total.unknown, total.row_count)
        ),
        brier_score=_divide(total.brier, total.known),
        brier_bounds=Bounds(_divide(total.brier_low, total.row_count), _divide(total.brier_high, total.row_count)),
        log_loss=_divide(total.log_loss, total.known),
        log_loss_bounds=Bounds(
            _divide(total.log_loss_low, total.row_count), _divide(total.log_loss_high, total.row_count)
        ),
        observed_expected_ratio=ratio_point,
        observed_expected_bounds=ratio_bounds,
        normalized_reliability=reliability_point,
        normalized_reliability_upper=reliability_upper,
        blocks=primary,
        doubled_blocks=doubled,
        passed=not reasons,
        reasons=reasons,
    )
