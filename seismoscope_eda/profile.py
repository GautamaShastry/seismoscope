"""Build a versioned retrospective profile from verified development manifests."""

from __future__ import annotations

import json
import re
from collections import Counter, defaultdict
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from itertools import product

from ingestion.clients.usgs import sha256_hex
from ingestion.config import IngestionConfig, historical_filters
from ingestion.manifests import ManifestStore, partition_scope
from ingestion.partitioning import TimeWindow, normalized_filter_params
from ingestion.storage.base import Storage
from seismoscope_bronze.source import Observation, read_snapshot
from seismoscope_eda.windows import (
    DEVELOPMENT_SPLITS,
    HORIZONS,
    THRESHOLDS,
    EdaError,
    IssuePlan,
    Span,
    ceil_day,
    combine_coverage,
)
from seismoscope_gold.analytics import GoldRelease, SilverEvent, build_release
from seismoscope_gold.geography import CANDIDATE_RESOLUTIONS, Geography, build_grid
from seismoscope_silver.catalog import Revision, project_silver


@dataclass(frozen=True)
class ManifestInput:
    batch_id: str
    uri: str
    sha256: str
    code_version: str
    committed_at: str
    start_inclusive: str
    end_exclusive: str
    raw_records: int


@dataclass(frozen=True)
class Month:
    month: str
    full_days_fetched: int
    observed_events: int
    missing_magnitude: int
    at_least_m4: int
    at_least_m5: int


@dataclass(frozen=True)
class Cell:
    cell_id: str
    positive: int
    negative: int


@dataclass(frozen=True)
class Samples:
    split: str
    horizon: int
    threshold: int
    potential_issue_days: int
    eligible_issue_days: int
    positive: int
    negative: int
    cells: tuple[Cell, ...]


@dataclass(frozen=True)
class Candidate:
    resolution: int
    release_id: str
    grid_version: str
    silver_sha256: str
    eligible_cells: int
    events_by_cell: dict[str, int]
    samples: tuple[Samples, ...]


@dataclass(frozen=True)
class Report:
    manifest_inputs: tuple[ManifestInput, ...]
    declared_coverage: tuple[tuple[str, str], ...]
    catalog: dict[str, object]
    months: tuple[Month, ...]
    magnitude_bins: dict[str, int]
    magnitude_types: dict[str, int]
    county_counts: dict[str, int]
    boundary_version: str
    ocean_version: str
    candidates: tuple[Candidate, ...]
    schema_version: str = "1.1.0"
    selected_resolution: None = None
    support_status: str = "pending_completeness_study_and_approval"
    catalog_semantics: str = "retrospective_available_revised_catalog"


def development_inputs(storage: Storage, batch_ids: Iterable[str]) -> tuple[ManifestInput, ...]:
    """Validate every requested manifest's scope before opening any raw object."""
    store = ManifestStore(storage)
    selected = sorted(set(batch_ids))
    if not selected:
        raise EdaError("at least one committed development batch is required")
    inputs = []
    dev_start, holdout_start = DEVELOPMENT_SPLITS[0].start, DEVELOPMENT_SPLITS[-1].end
    config = IngestionConfig(historical_min_magnitude=None)
    expected = normalized_filter_params(historical_filters(dev_start, holdout_start, config))
    for batch in selected:
        if not re.fullmatch(r"[0-9a-f]{32}", batch):
            raise EdaError("invalid committed batch ID")
        uri = f"control/committed/{batch}.json"
        raw = storage.read(uri)
        manifest = store.parse_metadata(batch, raw)
        start = manifest["coverage"]["start_inclusive"]
        end = manifest["coverage"]["end_exclusive"]
        if manifest["mode"] != "backfill" or (
            datetime.fromisoformat(start) < dev_start or datetime.fromisoformat(end) > holdout_start
        ):
            raise EdaError("EDA accepts only development-period occurrence backfills")
        for part in manifest["partitions"]:
            if partition_scope(part["query_params"]) != expected:
                raise EdaError("manifest does not have the all-magnitude earthquake study scope")
        inputs.append(
            ManifestInput(
                batch,
                uri,
                sha256_hex(raw),
                manifest["code_version"],
                manifest["committed_at"],
                start,
                end,
                manifest["raw_record_count"],
            )
        )
    return tuple(inputs)


def build_report(storage: Storage, batch_ids: Iterable[str], geography: Geography) -> Report:
    inputs = development_inputs(storage, batch_ids)
    coverage = combine_coverage(
        Span(datetime.fromisoformat(item.start_inclusive), datetime.fromisoformat(item.end_exclusive))
        for item in inputs
    )
    observations: list[Observation] = []
    for item in inputs:
        snapshot = read_snapshot(storage, item.uri, expected_manifest_sha256=item.sha256)
        bounds = TimeWindow.from_datetimes(
            datetime.fromisoformat(item.start_inclusive), datetime.fromisoformat(item.end_exclusive)
        )
        for observation in snapshot.observations:
            check_observation_bounds(observation, bounds)
        observations.extend(snapshot.observations)
    projected = project_silver(observations)
    events = tuple(active_event(row) for row in projected.current if row.event.is_active)
    if any(not any(span.start <= event.occurred_at < span.end for span in coverage) for event in events):
        raise EdaError("active event occurs outside the verified development acquisition")
    date_end = (coverage[-1].end - timedelta(microseconds=1)).date()
    plans = {
        (split.name, horizon): IssuePlan.build(coverage, split, horizon)
        for split, horizon in product(DEVELOPMENT_SPLITS, HORIZONS)
    }
    candidates = tuple(
        _candidate(build_release(events, geography, build_grid(resolution), date_end=date_end), plans)
        for resolution in CANDIDATE_RESOLUTIONS
    )
    if len({candidate.silver_sha256 for candidate in candidates}) != 1:
        raise EdaError("H3 candidates were evaluated on different Silver populations")
    history = Counter(row.canonical_event_id for row in projected.history)
    return Report(
        inputs,
        tuple((span.start.isoformat(), span.end.isoformat()) for span in coverage),
        {
            "raw_observations": projected.input_count,
            "accepted_observations": projected.accepted_count,
            "rejected_observations": len(projected.rejected),
            "rejections_by_reason": dict(sorted(Counter(row.reason for row in projected.rejected).items())),
            "current_events": len(events),
            "history_versions": len(projected.history),
            "ids_with_multiple_observed_versions": sum(count > 1 for count in history.values()),
            "unresolved_label_inputs": len(projected.rejected) + sum(row.magnitude is None for row in events),
            "acquisition_min_magnitude": None,
            "completeness_magnitude": None,
        },
        _months(coverage, events),
        dict(sorted(Counter(magnitude_bin(row.magnitude) for row in events).items())),
        dict(sorted(Counter(row.mag_type or "missing" for row in events).items())),
        dict(sorted(Counter(_county(row, geography) for row in events).items())),
        geography.boundary_version,
        geography.ocean_version,
        candidates,
    )


def check_observation_bounds(observation: Observation, bounds: TimeWindow) -> None:
    props = json.loads(observation.raw_feature).get("properties")
    occurred_ms = props.get("time") if isinstance(props, dict) else None
    if type(occurred_ms) is int and not bounds.contains_ms(occurred_ms):
        raise EdaError("raw event occurs outside its verified development manifest bounds")


def active_event(row: Revision) -> SilverEvent:
    event = row.event
    occurred, updated = event.occurred_at, row.source_updated_at
    lat, lon, depth = event.latitude, event.longitude, event.depth_km
    if occurred is None or updated is None or lat is None or lon is None or depth is None:
        raise EdaError("active Silver event lacks required profiling fields")
    return SilverEvent(
        row.canonical_event_id,
        row.version_id,
        occurred,
        updated,
        row.first_observed_at,
        row.payload_sha256,
        lat,
        lon,
        event.magnitude,
        event.mag_type,
        depth,
        event.negative_depth,
    )


def _months(coverage: tuple[Span, ...], events: tuple[SilverEvent, ...]) -> tuple[Month, ...]:
    fetched: Counter[str] = Counter()
    for span in coverage:
        for ordinal in range(span.start.date().toordinal(), ceil_day(span.end)):
            month = date.fromordinal(ordinal).strftime("%Y-%m")
            fetched[month] += int(ceil_day(span.start) <= ordinal < span.end.date().toordinal())
    by_month: dict[str, list[SilverEvent]] = defaultdict(list)
    for row in events:
        by_month[row.occurred_at.strftime("%Y-%m")].append(row)
    return tuple(
        Month(
            month,
            fetched[month],
            len(by_month[month]),
            sum(row.magnitude is None for row in by_month[month]),
            sum(row.magnitude is not None and row.magnitude >= 4 for row in by_month[month]),
            sum(row.magnitude is not None and row.magnitude >= 5 for row in by_month[month]),
        )
        for month in sorted(fetched)
    )


def magnitude_bin(value: float | None) -> str:
    if value is None:
        return "missing"
    bins = ((0, "<0"), (1, "[0,1)"), (2, "[1,2)"), (2.5, "[2,2.5)"), (3, "[2.5,3)"), (4, "[3,4)"), (5, "[4,5)"))
    for upper, label in bins:
        if value < upper:
            return label
    return ">=5"


def _county(event: SilverEvent, geography: Geography) -> str:
    status, fips = geography.classify(event.longitude, event.latitude)
    return fips or status


def _candidate(release: GoldRelease, plans: dict[tuple[str, int], IssuePlan]) -> Candidate:
    cells = sorted(row.cell_id for row in release.cells)
    events = Counter(event.cell_id for event in release.facts)
    by_threshold: dict[tuple[str, int], list[datetime]] = defaultdict(list)
    for event in release.facts:
        for threshold in THRESHOLDS:
            if event.magnitude is not None and event.magnitude >= threshold:
                by_threshold[event.cell_id, threshold].append(event.occurred_at)
    samples = []
    for (split, horizon), plan in plans.items():
        for threshold in THRESHOLDS:
            counts = []
            for cell in cells:
                count = plan.count(by_threshold.get((cell, threshold), []))
                counts.append(Cell(cell, count.positive, count.negative))
            samples.append(
                Samples(
                    split,
                    horizon,
                    threshold,
                    plan.potential,
                    plan.eligible,
                    sum(cell.positive for cell in counts),
                    sum(cell.negative for cell in counts),
                    tuple(counts),
                )
            )
    metadata = release.metadata
    return Candidate(
        metadata.resolution,
        metadata.release_id,
        metadata.grid_version,
        metadata.silver_sha256,
        len(cells),
        {cell: events[cell] for cell in cells},
        tuple(samples),
    )
