"""Measure all-magnitude development coverage and H3 label support."""

from __future__ import annotations

from collections import Counter, defaultdict
from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import date, datetime
from decimal import ROUND_HALF_UP, Decimal
from itertools import chain, product
from math import e, fsum, log10
from pathlib import Path
from typing import NamedTuple

from ingestion.storage.base import Storage
from seismoscope_eda.catalog import project_development
from seismoscope_eda.profile import ManifestInput, active_event, development_inputs, magnitude_bin
from seismoscope_eda.windows import (
    DEVELOPMENT_SPLITS,
    HORIZONS,
    THRESHOLDS,
    VALIDATION_FOLDS,
    EdaError,
    IssuePlan,
    Span,
    ceil_day,
    combine_coverage,
)
from seismoscope_gold.analytics import SilverEvent
from seismoscope_gold.geography import CANDIDATE_RESOLUTIONS, Geography, build_grid

WARMUP_DAYS = 365
MIN_ISSUES = 45
MIN_CLASS = 5
MIN_AREA_RETENTION = 0.90
MIN_TAIL_EVENTS = 100
MIN_OCCUPIED_BINS = 5
_REGIONS = ("county", "offshore", "outside_california")


@dataclass(frozen=True)
class TailFit:
    cutoff: float
    events: int
    occupied_bins: int
    b_value: float
    fit_percent: float


@dataclass(frozen=True)
class Completeness:
    observed_events: int
    missing: int
    outside_fit_range: int
    magnitude_0_1_bins: dict[int, int]
    max_curvature: float | None
    first_r90: float | None
    first_r95: float | None
    fits: tuple[TailFit, ...]


class Labels(NamedTuple):
    positive: int
    negative: int
    unknown: int


@dataclass(frozen=True)
class Support:
    threshold: int
    horizon: int
    eligible_dates: dict[str, int]
    positive_labels: dict[str, int]
    negative_labels: dict[str, int]
    unknown_labels: dict[str, int]
    screened_cells: tuple[str, ...]
    screened_area_fraction: float
    validation_fold_dates: dict[str, int]
    validation_fold_cells_with_both_classes: dict[str, int]


@dataclass(frozen=True)
class GridStudy:
    resolution: int
    grid_version: str
    eligible_cells: int
    targets: tuple[Support, ...]


@dataclass(frozen=True)
class Study:
    manifest_inputs: tuple[ManifestInput, ...]
    declared_coverage: tuple[tuple[str, str], ...]
    catalog: dict[str, int]
    rejections_by_reason: dict[str, int]
    months: dict[str, dict[str, int]]
    magnitude_bins: dict[str, int]
    magnitude_types: dict[str, int]
    county_counts: dict[str, int]
    boundary_version: str
    ocean_version: str
    completeness: dict[str, Completeness]
    grids: tuple[GridStudy, ...]
    candidate_resolution: int | None
    full_development_coverage: bool
    warmup_days: int = WARMUP_DAYS
    minimum_known_issue_dates_per_split: int = MIN_ISSUES
    minimum_labels_per_class_per_split: int = MIN_CLASS
    minimum_relative_area_retention: float = MIN_AREA_RETENTION
    minimum_tail_events: int = MIN_TAIL_EVENTS
    minimum_occupied_tail_bins: int = MIN_OCCUPIED_BINS
    schema_version: str = "1.0.0"
    catalog_semantics: str = "retrospective_available_revised_catalog"
    support_status: str = "screening_only_pending_human_approval"


@dataclass
class _Histogram:
    bins: Counter[int] = field(default_factory=Counter)
    missing: int = 0
    outside: int = 0

    def count(self, magnitude: float | None, bin_index: int | None) -> None:
        if magnitude is None:
            self.missing += 1
        elif bin_index is None:
            self.outside += 1
        else:
            self.bins[bin_index] += 1

    def fit(self) -> Completeness:
        fits = []
        peak = None
        if self.bins:
            largest = max(self.bins)
            peak = min(self.bins, key=lambda group: (-self.bins[group], group)) / 10
            for cutoff in range(min(self.bins), min(largest, 50) + 1):
                tail = {group: count for group, count in self.bins.items() if group >= cutoff}
                n = sum(tail.values())
                if n < MIN_TAIL_EVENTS or len(tail) < MIN_OCCUPIED_BINS:
                    break
                mean = sum(group * count for group, count in tail.items()) / (10 * n)
                b = log10(e) / (mean - (cutoff - 0.5) / 10)
                residual = total = 0.0
                cumulative = n
                for group in range(cutoff, largest + 1):
                    residual += abs(cumulative - n * 10 ** (-b * (group - cutoff) / 10))
                    total += cumulative
                    cumulative -= tail.get(group, 0)
                fits.append(TailFit(cutoff / 10, n, len(tail), b, 100 * (1 - residual / total)))
        return Completeness(
            self.bins.total() + self.missing + self.outside,
            self.missing,
            self.outside,
            dict(sorted(self.bins.items())),
            peak,
            next((fit.cutoff for fit in fits if fit.fit_percent >= 90), None),
            next((fit.cutoff for fit in fits if fit.fit_percent >= 95), None),
            tuple(fits),
        )


def _bin_index(value: float | None) -> int | None:
    # Protect the fit from anomalous source magnitudes; retain them in catalog counts.
    if value is None or not -10 <= value <= 10:
        return None
    return int((Decimal(str(value)) * 10).to_integral_value(rounding=ROUND_HALF_UP))


def fit_tail(magnitudes: Iterable[float | None]) -> Completeness:
    """Return a frequency histogram and Gutenberg-Richter fit sensitivity."""
    histogram = _Histogram()
    for magnitude in magnitudes:
        histogram.count(magnitude, _bin_index(magnitude))
    return histogram.fit()


def label_counts(plan: IssuePlan, observed: Iterable[datetime], unknown: Iterable[datetime]) -> Labels:
    """Known positives take precedence over windows with an unknown magnitude."""
    dates = tuple(observed)
    positive = plan.count(dates).positive
    possible = plan.count(chain(dates, unknown)).positive
    return Labels(positive, plan.eligible - possible, possible - positive)


def _grid_study(
    resolution: int,
    events: Iterable[SilverEvent],
    plans: dict[int, dict[str, IssuePlan]],
    fold_plans: dict[int, dict[str, IssuePlan]],
) -> GridStudy:
    grid = build_grid(resolution)
    area = fsum(cell.clipped_area_km2 for cell in grid.cells.values())
    by_threshold: dict[tuple[str, int], list[datetime]] = defaultdict(list)
    unknown: dict[str, list[datetime]] = defaultdict(list)
    for event in events:
        cell = grid.assign(event.longitude, event.latitude)
        if event.magnitude is None:
            unknown[cell].append(event.occurred_at)
        else:
            for threshold in THRESHOLDS:
                if event.magnitude >= threshold:
                    by_threshold[cell, threshold].append(event.occurred_at)
    targets = []
    for horizon, threshold in product(HORIZONS, THRESHOLDS):
        eligible = {split: plan.eligible for split, plan in plans[horizon].items()}
        totals: dict[str, Counter[str]] = {split: Counter() for split in eligible}
        selected = []
        fold_support = dict.fromkeys(fold_plans[horizon], 0)
        for cell in sorted(grid.cells):
            dates = by_threshold.get((cell, threshold), [])
            labels = {split: label_counts(plan, dates, unknown.get(cell, [])) for split, plan in plans[horizon].items()}
            for split, count in labels.items():
                totals[split].update(count._asdict())
            if all(
                count.positive + count.negative >= MIN_ISSUES and min(count.positive, count.negative) >= MIN_CLASS
                for count in labels.values()
            ):
                selected.append(cell)
                for fold, plan in fold_plans[horizon].items():
                    counts = label_counts(plan, dates, unknown.get(cell, []))
                    fold_support[fold] += int(counts.positive > 0 and counts.negative > 0)
        fraction = fsum(grid.cells[cell].clipped_area_km2 for cell in selected) / area
        targets.append(
            Support(
                threshold,
                horizon,
                eligible,
                {split: totals[split]["positive"] for split in eligible},
                {split: totals[split]["negative"] for split in eligible},
                {split: totals[split]["unknown"] for split in eligible},
                tuple(selected),
                fraction,
                {fold: plan.eligible for fold, plan in fold_plans[horizon].items()},
                fold_support,
            )
        )
    return GridStudy(resolution, grid.version, len(grid.cells), tuple(targets))


def _candidate(grids: tuple[GridStudy, ...]) -> int | None:
    fractions: dict[tuple[int, int], float] = {}
    for grid in grids:
        for group in grid.targets:
            key = (group.horizon, group.threshold)
            fractions[key] = max(fractions.get(key, 0.0), group.screened_area_fraction)
    if not any(fractions.values()):
        return None
    return max(
        (
            grid.resolution
            for grid in grids
            if all(
                group.screened_area_fraction >= MIN_AREA_RETENTION * fractions[group.horizon, group.threshold]
                for group in grid.targets
            )
        ),
        default=None,
    )


@dataclass
class _Catalog:
    counts: Counter[str] = field(default_factory=Counter)
    rejections: Counter[str] = field(default_factory=Counter)
    months: dict[str, Counter[str]] = field(default_factory=lambda: defaultdict(Counter))
    bins: Counter[str] = field(default_factory=Counter)
    types: Counter[str] = field(default_factory=Counter)
    counties: Counter[str] = field(default_factory=Counter)
    strata: dict[str, _Histogram] = field(default_factory=lambda: defaultdict(_Histogram))
    target_events: list[SilverEvent] = field(default_factory=list)

    def add_event(self, event: SilverEvent, geography: Geography) -> None:
        magnitude = event.magnitude
        month = self.months[event.occurred_at.strftime("%Y-%m")]
        month["events"] += 1
        month["missing_magnitude"] += magnitude is None
        self.counts["active_events"] += 1
        mag_type = event.mag_type or "missing"
        self.bins[magnitude_bin(magnitude)] += 1
        self.types[mag_type] += 1
        status, fips = geography.classify(event.longitude, event.latitude)
        self.counties[fips or status] += 1
        year = event.occurred_at.year
        training, validation = DEVELOPMENT_SPLITS
        split = training.name if event.occurred_at < validation.start else validation.name
        region = f"{split}/region/{status}"
        group = _bin_index(magnitude)
        for key in (f"year/{year}", f"year/{year}/region/{status}", region, f"{region}/mag_type/{mag_type}"):
            self.strata[key].count(magnitude, group)
        if magnitude is None or magnitude >= THRESHOLDS[0]:
            self.target_events.append(event)


def build_study(storage: Storage, batch_ids: Iterable[str], geography: Geography, work_dir: Path) -> Study:
    inputs = development_inputs(storage, batch_ids)
    coverage = combine_coverage(
        Span(datetime.fromisoformat(item.start_inclusive), datetime.fromisoformat(item.end_exclusive))
        for item in inputs
    )
    catalog = _Catalog()
    for span in coverage:
        for day in range(ceil_day(span.start), span.end.date().toordinal()):
            catalog.months[date.fromordinal(day).strftime("%Y-%m")]["full_days_fetched"] += 1
    for split, region in product(DEVELOPMENT_SPLITS, _REGIONS):
        catalog.strata[f"{split.name}/region/{region}"] = _Histogram()
    for projected in project_development(storage, inputs, work_dir):
        catalog.counts["raw_observations"] += projected.input_count
        catalog.counts["accepted_observations"] += projected.accepted_count
        catalog.counts["rejected_observations"] += len(projected.rejected)
        catalog.counts["history_versions"] += len(projected.history)
        history = Counter(row.canonical_event_id for row in projected.history)
        catalog.counts["ids_with_multiple_observed_versions"] += sum(count > 1 for count in history.values())
        catalog.rejections.update(row.reason for row in projected.rejected)
        for row in projected.current:
            if row.event.is_active:
                catalog.add_event(active_event(row), geography)
    if catalog.counts["raw_observations"] != sum(item.raw_records for item in inputs):
        raise EdaError("projected observation count differs from verified manifest totals")
    plans = {
        horizon: {
            split.name: IssuePlan.build(coverage, split, horizon, warmup_days=WARMUP_DAYS, stride=horizon)
            for split in DEVELOPMENT_SPLITS
        }
        for horizon in HORIZONS
    }
    fold_plans = {
        horizon: {
            fold.name: IssuePlan.build(coverage, fold, horizon, warmup_days=WARMUP_DAYS, stride=horizon)
            for fold in VALIDATION_FOLDS
        }
        for horizon in HORIZONS
    }
    grids = tuple(
        _grid_study(resolution, catalog.target_events, plans, fold_plans) for resolution in CANDIDATE_RESOLUTIONS
    )
    complete = coverage == (Span(DEVELOPMENT_SPLITS[0].start, DEVELOPMENT_SPLITS[-1].end),)
    return Study(
        inputs,
        tuple((span.start.isoformat(), span.end.isoformat()) for span in coverage),
        dict(catalog.counts),
        dict(catalog.rejections),
        {month: dict(counts) for month, counts in catalog.months.items()},
        dict(catalog.bins),
        dict(catalog.types),
        dict(catalog.counties),
        geography.boundary_version,
        geography.ocean_version,
        {key: histogram.fit() for key, histogram in catalog.strata.items()},
        grids,
        _candidate(grids) if complete else None,
        complete,
    )
