"""Run the approved retrospective development evaluation from private local artifacts."""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta
from itertools import product
from math import isclose
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import cast

from shapely import from_wkt
from shapely.errors import GEOSException

from forecasting.evaluation import Evaluation, GatePolicy, ScoredRow, evaluate
from forecasting.features import Event, Timeline, issue_dates
from forecasting.models.poisson import Rate, TrainingCell, fit_rates
from seismoscope_eda.study import WARMUP_DAYS
from seismoscope_eda.windows import (
    DEVELOPMENT_SPLITS,
    HORIZONS,
    THRESHOLDS,
    VALIDATION_FOLDS,
    EdaError,
    IssuePlan,
    Span,
    combine_coverage,
)
from seismoscope_gold.geography import CountyStatus, GeographyError, Grid, build_grid
from seismoscope_gold.references import load_references

_CATALOG_SEMANTICS = "retrospective_available_revised_catalog"
_RESOLUTION = 3
_TARGETS = tuple(product(THRESHOLDS, HORIZONS))
_PRIOR_DAYS = 365.0
_FEATURE_THRESHOLDS = (3.0, 3.5, 4.0)
_DEFAULT_POLICY = GatePolicy()
_REGIONS: tuple[CountyStatus, ...] = ("county", "offshore", "outside_california")


@dataclass(frozen=True)
class CellSeries:
    area_km2: float
    timeline: Timeline


@dataclass(frozen=True)
class FoldAudit:
    start: str
    end_exclusive: str
    exposure_days: float
    pooled_known_events: int
    pooled_unknown_events: int
    issue_dates: int
    missing_rate_rows: int


@dataclass
class FeatureAudit:
    threshold: float
    lookback_days: int
    windows: int = 0
    known_events_in_windows: int = 0
    maximum_events_in_windows: int = 0
    ambiguous_windows: int = 0


@dataclass(frozen=True)
class RegionSensitivity:
    omitted_region: CountyStatus
    remaining_cells: int
    evaluation: Evaluation | None


@dataclass(frozen=True)
class TargetResult:
    threshold: int
    horizon_days: int
    screened_cells: tuple[str, ...]
    folds: tuple[FoldAudit, ...]
    features: tuple[FeatureAudit, ...]
    evaluation: Evaluation | None
    region_sensitivity: tuple[RegionSensitivity, ...]
    probability: None
    reasons: tuple[str, ...]
    release_hold_reasons: tuple[str, ...] = ("cell_completeness_unverified", "holdout_sealed")


def _development_coverage(spans: Sequence[Span]) -> tuple[Span, ...]:
    coverage = combine_coverage(spans)
    if not coverage or coverage[0].start < DEVELOPMENT_SPLITS[0].start or coverage[-1].end > DEVELOPMENT_SPLITS[-1].end:
        raise ValueError("coverage must stay inside the 2000-2022 development period")
    return coverage


def _training(cells: Mapping[str, CellSeries], spans: Sequence[Span], threshold: int) -> tuple[TrainingCell, ...]:
    exposure = sum((span.end - span.start) / timedelta(days=1) for span in spans)
    training = []
    for cell, series in cells.items():
        counts = [series.timeline.training_counts(span.start, span.end, threshold=threshold) for span in spans]
        training.append(
            TrainingCell(
                cell, series.area_km2, exposure, sum(known for known, _ in counts), sum(null for _, null in counts)
            )
        )
    return tuple(training)


def _forecast_rows(
    cells: Mapping[str, CellSeries],
    screened: Sequence[str],
    rates: Mapping[str, Rate | None],
    dates: Sequence[datetime],
    threshold: int,
    horizon: int,
) -> list[ScoredRow]:
    rows: list[ScoredRow] = []
    for cell in screened:
        rate = rates[cell]
        if rate is None:
            continue
        lower, upper = rate.probabilities(horizon)
        timeline = cells[cell].timeline
        rows.extend(
            ScoredRow(issue, cell, lower, upper, timeline.outcome(issue, horizon_days=horizon, threshold=threshold))
            for issue in dates
        )
    return rows


def _feature_audit(cells: Mapping[str, CellSeries], rows: Sequence[ScoredRow]) -> tuple[FeatureAudit, ...]:
    audits = tuple(FeatureAudit(threshold, lookback) for threshold, lookback in product(_FEATURE_THRESHOLDS, HORIZONS))
    for row in rows:
        timeline = cells[row.cell_id].timeline
        for audit in audits:
            features = timeline.features(row.issue_at, lookback_days=audit.lookback_days, threshold=audit.threshold)
            audit.windows += 1
            audit.known_events_in_windows += features.events
            audit.maximum_events_in_windows += features.events + features.unknown_magnitudes
            audit.ambiguous_windows += int(features.unknown_magnitudes > 0)
    return audits


def _region_sensitivity(
    rows: Sequence[ScoredRow], regions: Mapping[str, CountyStatus], horizon: int, policy: GatePolicy
) -> tuple[RegionSensitivity, ...]:
    sensitivities = []
    scored_cells = {row.cell_id for row in rows}
    screened_regions = {regions[cell] for cell in scored_cells}
    for region in _REGIONS:
        if region not in screened_regions:
            continue
        remaining = {cell for cell in scored_cells if regions[cell] != region}
        scores = (
            evaluate((row for row in rows if row.cell_id in remaining), horizon_days=horizon, policy=policy)
            if remaining
            else None
        )
        sensitivities.append(RegionSensitivity(region, len(remaining), scores))
    return tuple(sensitivities)


def run_development(
    cells: Mapping[str, CellSeries],
    coverage: Sequence[Span],
    screens: Mapping[tuple[int, int], tuple[str, ...]],
    *,
    regions: Mapping[str, CountyStatus] | None = None,
    policy: GatePolicy = _DEFAULT_POLICY,
) -> tuple[TargetResult, ...]:
    """Evaluate only screened development targets using a fixed, full-grid fit pool."""
    coverage = _development_coverage(coverage)
    results = []
    for threshold, horizon in _TARGETS:
        screened = screens.get((threshold, horizon), ())
        if not screened:
            results.append(TargetResult(threshold, horizon, (), (), (), None, (), None, ("no_screened_cells",)))
            continue
        if len(set(screened)) != len(screened) or not cells.keys() >= set(screened):
            raise ValueError("screened IDs must be unique and present on the fitting grid")
        rows: list[ScoredRow] = []
        audits = []
        for fold in VALIDATION_FOLDS:
            training = _training(
                cells,
                [Span(span.start, min(span.end, fold.start)) for span in coverage if span.start < fold.start],
                threshold,
            )
            rates = fit_rates(training, prior_days=_PRIOR_DAYS)
            dates = tuple(issue_dates(IssuePlan.build(coverage, fold, horizon, warmup_days=WARMUP_DAYS)))
            scored = _forecast_rows(cells, screened, rates, dates, threshold, horizon)
            rows.extend(scored)
            audits.append(
                FoldAudit(
                    fold.start.isoformat(),
                    fold.end.isoformat(),
                    training[0].exposure_days,
                    sum(cell.known_events for cell in training),
                    sum(cell.unknown_events for cell in training),
                    len(dates),
                    len(screened) * len(dates) - len(scored),
                )
            )
        reasons: tuple[str, ...]
        if any(fold.missing_rate_rows for fold in audits):
            result, reasons = None, ("missing_training_rate",)
        elif not rows:
            result, reasons = None, ("no_eligible_issue_dates",)
        else:
            result = evaluate(rows, horizon_days=horizon, policy=policy)
            reasons = result.reasons
        sensitivity = _region_sensitivity(rows, regions, horizon, policy) if result is not None and regions else ()
        results.append(
            TargetResult(
                threshold,
                horizon,
                screened,
                tuple(audits),
                _feature_audit(cells, rows),
                result,
                sensitivity,
                None,
                reasons,
            )
        )
    return tuple(results)


def _object(value: object) -> dict[str, object]:
    if not isinstance(value, dict) or not all(isinstance(key, str) for key in value):
        raise ValueError("expected a JSON object")
    return cast(dict[str, object], value)


def _array(value: object) -> list[object]:
    if not isinstance(value, list):
        raise ValueError("expected a JSON array")
    return cast(list[object], value)


def _time(value: object) -> datetime:
    if not isinstance(value, str):
        raise ValueError("expected an ISO UTC timestamp")
    return datetime.fromisoformat(value)


def _number(value: object) -> float:
    if type(value) not in (int, float):
        raise ValueError("expected a numeric catalog value")
    return cast(float, value)


def _read(path: Path) -> tuple[bytes, str]:
    raw = path.read_bytes()
    return raw, hashlib.sha256(raw).hexdigest()


def _cells(catalog: Mapping[str, object], grid: Grid, coverage: Sequence[Span]) -> dict[str, CellSeries]:
    catalog_cells = _object(catalog["cells"])
    if catalog_cells.keys() != grid.cells.keys():
        raise ValueError("catalog must contain every cell on the versioned grid")
    cells = {}
    for cell_id, value in catalog_cells.items():
        cell = _object(value)
        area = _number(cell["area_km2"])
        if not isclose(area, grid.cells[cell_id].clipped_area_km2, rel_tol=1e-9):
            raise ValueError("catalog cell area differs from the versioned grid")
        events = []
        for entry in _array(cell["events"]):
            timestamp, magnitude, depth = _array(entry)
            event = Event(_time(timestamp), None if magnitude is None else _number(magnitude), _number(depth))
            if not any(span.start <= event.occurred_at < span.end for span in coverage) or (
                event.magnitude is not None and event.magnitude < _FEATURE_THRESHOLDS[0]
            ):
                raise ValueError("event is outside the prepared development scope")
            events.append(event)
        cells[cell_id] = CellSeries(area, Timeline(events))
    return cells


def _screens(study: Mapping[str, object], grid: Grid) -> dict[tuple[int, int], tuple[str, ...]]:
    grids = [_object(value) for value in _array(study["grids"])]
    matches = [value for value in grids if value["resolution"] == grid.resolution]
    if (
        len(matches) != 1
        or matches[0]["grid_version"] != grid.version
        or matches[0]["eligible_cells"] != len(grid.cells)
    ):
        raise ValueError("EDA grid identity differs from the prepared grid")
    screens = {}
    for entry in _array(matches[0]["targets"]):
        target = _object(entry)
        threshold, horizon = target["threshold"], target["horizon"]
        ids = tuple(_array(target["screened_cells"]))
        if (
            not isinstance(threshold, int)
            or not isinstance(horizon, int)
            or (threshold, horizon) not in _TARGETS
            or (threshold, horizon) in screens
            or not all(isinstance(cell, str) and cell in grid.cells for cell in ids)
            or len(ids) != len(set(ids))
        ):
            raise ValueError("invalid EDA target screen")
        screens[threshold, horizon] = tuple(sorted(cast(tuple[str, ...], ids)))
    if screens.keys() != set(_TARGETS):
        raise ValueError("EDA report must contain all development targets")
    return screens


def _broad_regions(reference_root: Path, grid: Grid, study: Mapping[str, object]) -> dict[str, CountyStatus]:
    geography = load_references(reference_root)
    if geography.boundary_version != study["boundary_version"] or geography.ocean_version != study["ocean_version"]:
        raise ValueError("boundary references differ from the EDA study")
    regions = {}
    for cell_id, cell in grid.cells.items():
        point = from_wkt(cell.geometry_wkt).representative_point()
        regions[cell_id], _ = geography.classify(point.x, point.y)
    return regions


def evaluate_catalog(
    catalog_path: Path,
    expected_catalog_sha256: str,
    study_path: Path,
    expected_study_sha256: str,
    reference_root: Path,
    output: Path,
) -> None:
    paths = (catalog_path.resolve(), study_path.resolve(), output.resolve())
    if len(set(paths)) != len(paths):
        raise ValueError("catalog, EDA report and output must be distinct files")
    study_raw, study_sha256 = _read(study_path)
    if study_sha256 != expected_study_sha256:
        raise ValueError("EDA study checksum mismatch")
    study = _object(json.loads(study_raw))
    catalog_raw, catalog_sha256 = _read(catalog_path)
    if catalog_sha256 != expected_catalog_sha256:
        raise ValueError("prepared catalog checksum mismatch")
    catalog = _object(json.loads(catalog_raw))
    grid = build_grid(_RESOLUTION)
    if (
        catalog["schema_version"] != "1.0.0"
        or study["schema_version"] != "1.0.0"
        or catalog["catalog_semantics"] != _CATALOG_SEMANTICS
        or study["catalog_semantics"] != _CATALOG_SEMANTICS
        or catalog["resolution"] != grid.resolution
        or study["candidate_resolution"] != grid.resolution
        or catalog["grid_version"] != grid.version
        or catalog["minimum_known_magnitude"] != _FEATURE_THRESHOLDS[0]
        or catalog["manifest_inputs"] != study["manifest_inputs"]
        or catalog["coverage"] != study["declared_coverage"]
        or catalog["active_events"] != _object(study["catalog"])["active_events"]
        or catalog["rejected_observations"] != _object(study["catalog"])["rejected_observations"]
    ):
        raise ValueError("prepared catalog differs from the EDA study's lineage or scope")
    spans = []
    for entry in _array(catalog["coverage"]):
        start, end = _array(entry)
        spans.append(Span(_time(start), _time(end)))
    coverage = _development_coverage(spans)
    cells = _cells(catalog, grid, coverage)
    screens = _screens(study, grid)
    regions = _broad_regions(reference_root, grid, study)
    results = run_development(cells, coverage, screens, regions=regions)
    metadata = {key: catalog[key] for key in ("manifest_inputs", "coverage", "resolution", "grid_version")}
    report = {
        **metadata,
        "schema_version": "1.0.0",
        "catalog_sha256": catalog_sha256,
        "study_sha256": study_sha256,
        "catalog_semantics": _CATALOG_SEMANTICS,
        "scope": "development_only",
        "screen_semantics": "exploratory_conditional_on_development_labels",
        "cell_completeness": "unverified",
        "prior_days": _PRIOR_DAYS,
        "warmup_days": WARMUP_DAYS,
        "fitting_cells": len(cells),
        "policy": asdict(_DEFAULT_POLICY),
        "boundary_version": study["boundary_version"],
        "ocean_version": study["ocean_version"],
        "region_assignment": "representative_point_of_clipped_cell",
        "targets": [asdict(result) for result in results],
    }
    output.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=output.parent, prefix="evaluation-") as scratch:
        staged = Path(scratch) / "evaluation.json"
        staged.write_text(
            json.dumps(report, allow_nan=False, sort_keys=True, indent=2) + "\n", encoding="utf-8", newline="\n"
        )
        staged.replace(output)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--catalog", type=Path, required=True)
    parser.add_argument("--catalog-sha256", required=True)
    parser.add_argument("--study", type=Path, required=True)
    parser.add_argument("--study-sha256", required=True)
    parser.add_argument("--reference-root", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args(argv)
    try:
        evaluate_catalog(
            args.catalog, args.catalog_sha256, args.study, args.study_sha256, args.reference_root, args.output
        )
    except (EdaError, GEOSException, GeographyError, KeyError, OSError, ValueError) as exc:
        sys.stderr.write(f"development evaluation failed: {exc}\n")
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
