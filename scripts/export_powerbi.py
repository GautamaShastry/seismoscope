"""Build a private Power BI project from one verified development Gold release."""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import shutil
import sqlite3
import sys
from collections.abc import Iterable, Sequence
from contextlib import closing
from datetime import UTC, date, datetime, timedelta
from math import isclose
from pathlib import Path
from tempfile import TemporaryDirectory

from ingestion.manifests import ManifestError
from ingestion.partitioning import TimeWindow
from ingestion.storage.base import StorageError
from ingestion.storage.local import LocalStorage
from seismoscope_bronze.source import BronzeError, read_snapshot
from seismoscope_eda.profile import (
    ManifestInput,
    active_event,
    check_observation_bounds,
    development_inputs,
    magnitude_bin,
)
from seismoscope_eda.windows import EdaError
from seismoscope_gold.analytics import DailyActivity, GoldRelease, build_release
from seismoscope_gold.geography import CANDIDATE_RESOLUTIONS, GeographyError, build_grid
from seismoscope_gold.references import load_references
from seismoscope_silver.catalog import SilverError, project_silver

_PROJECT = Path(__file__).resolve().parents[1] / "powerbi"
_BAND_ORDER = {
    name: index
    for index, name in enumerate(("<0", "[0,1)", "[1,2)", "[2,2.5)", "[2.5,3)", "[3,4)", "[4,5)", ">=5", "missing"))
}


class ExportError(Exception):
    """The Gold tables or Power BI export did not reconcile."""


def _same_value(left: float | None, right: float | None) -> bool:
    if left is None or right is None:
        return left is right
    return isclose(left, right, abs_tol=1e-9)


def reconcile_gold(release: GoldRelease) -> dict[str, int]:
    """Recompute independent county and H3 daily aggregates using SQL."""
    expected = {(row.region_type, row.region_id, row.calendar_date.isoformat()): row for row in release.activity}
    if len(expected) != len(release.activity) or any(row.release_id != release.release_id for row in release.activity):
        raise ExportError("Gold activity has duplicate keys or mixed releases")
    with closing(sqlite3.connect(":memory:")) as db:
        db.execute(
            """CREATE TABLE fact (
                event_id TEXT PRIMARY KEY, event_date TEXT NOT NULL, county TEXT NOT NULL, cell TEXT NOT NULL,
                magnitude REAL, depth REAL NOT NULL, negative_depth INTEGER NOT NULL
            )"""
        )
        counties = {row.county_fips for row in release.counties} | {"offshore", "outside_california"}
        cells = {row.cell_id for row in release.cells}
        dates = {row.calendar_date for row in release.dates}
        for row in release.facts:
            if (
                row.release_id != release.release_id
                or (row.county_fips or row.county_status) not in counties
                or row.cell_id not in cells
                or row.calendar_date not in dates
            ):
                raise ExportError("Gold fact has a missing dimension row or mixed release")
        db.executemany(
            "INSERT INTO fact VALUES (?, ?, ?, ?, ?, ?, ?)",
            (
                (
                    row.canonical_event_id,
                    row.calendar_date.isoformat(),
                    row.county_fips or row.county_status,
                    row.cell_id,
                    row.magnitude,
                    row.depth_km,
                    row.negative_depth,
                )
                for row in release.facts
            ),
        )
        actual = db.execute(
            """SELECT 'county', county, event_date, COUNT(*), COUNT(magnitude),
                      AVG(magnitude), MAX(magnitude), AVG(depth), SUM(negative_depth)
               FROM fact GROUP BY county, event_date
               UNION ALL
               SELECT 'h3', cell, event_date, COUNT(*), COUNT(magnitude),
                      AVG(magnitude), MAX(magnitude), AVG(depth), SUM(negative_depth)
               FROM fact GROUP BY cell, event_date"""
        ).fetchall()
        counts, known = db.execute("SELECT COUNT(*), COUNT(magnitude) FROM fact").fetchone()
    if len(actual) != len(expected) or counts != release.metadata.event_count:
        raise ExportError("Gold county and H3 daily groups or fact totals do not reconcile")
    family_counts = {"county": 0, "h3": 0}
    for family, region, occurred, *values in actual:
        summary: DailyActivity | None = expected.get((family, region, occurred))
        if summary is None or not all(_same_value(x, y) for x, y in zip(values, summary[4:], strict=True)):
            raise ExportError("Gold county and H3 daily aggregates do not reconcile")
        family_counts[family] += values[0]
    if any(counts != count for count in family_counts.values()):
        raise ExportError("Gold county and H3 totals must each equal the event fact")
    return {
        "fact_events": counts,
        "known_magnitudes": known,
        "county_events": family_counts["county"],
        "h3_events": family_counts["h3"],
    }


def _csv(path: Path, fields: Sequence[str], rows: Iterable[Sequence[object]]) -> None:
    with path.open("w", encoding="utf-8", newline="") as dest:
        writer = csv.writer(dest)
        writer.writerow(fields)
        writer.writerows(rows)


def _stamp(value: datetime) -> str:
    return value.astimezone(UTC).replace(tzinfo=None).isoformat(sep=" ", timespec="milliseconds")


def _calendar_row(day: date) -> tuple[date, date, int]:
    return day, day.replace(day=1), day.year


def export_gold(release: GoldRelease, source: ManifestInput, path: Path) -> None:
    """Export the report star and independent Gold daily audit data."""
    start, end = datetime.fromisoformat(source.start_inclusive), datetime.fromisoformat(source.end_exclusive)
    _csv(
        path / "earthquakes.csv",
        (
            "Event ID",
            "Occurrence Date",
            "Revision Date",
            "Occurrence UTC",
            "Revision UTC",
            "Magnitude",
            "Magnitude Type",
            "Magnitude Band",
            "Magnitude Band Order",
            "Depth Km",
            "Latitude",
            "Longitude",
            "Region Key",
            "Cell ID",
            "Release ID",
        ),
        (
            (
                row.canonical_event_id,
                row.calendar_date,
                row.source_updated_at.date(),
                _stamp(row.occurred_at),
                _stamp(row.source_updated_at),
                row.magnitude,
                row.mag_type,
                band,
                _BAND_ORDER[band],
                row.depth_km,
                row.latitude,
                row.longitude,
                row.county_fips or row.county_status,
                row.cell_id,
                row.release_id,
            )
            for row in release.facts
            for band in (magnitude_bin(row.magnitude),)
        ),
    )
    _csv(
        path / "calendar.csv",
        ("Date", "Month Start", "Year"),
        (_calendar_row(row.calendar_date) for row in release.dates if start.date() <= row.calendar_date),
    )
    revision_dates = sorted({row.source_updated_at.date() for row in release.facts})
    _csv(path / "revision_calendar.csv", ("Date", "Month Start", "Year"), map(_calendar_row, revision_dates))
    regions = [(row.county_fips, row.name) for row in release.counties]
    regions += [("offshore", "Offshore"), ("outside_california", "Outside California counties")]
    _csv(path / "regions.csv", ("Region Key", "Region"), regions)
    _csv(
        path / "cells.csv",
        ("Cell ID", "Resolution", "Clipped Area Km2"),
        ((row.cell_id, row.resolution, row.clipped_area_km2) for row in release.cells),
    )
    _csv(
        path / "release.csv",
        ("Release ID", "Batch ID", "Coverage Start UTC", "Coverage End UTC", "Snapshot Committed UTC"),
        [
            (
                release.release_id,
                source.batch_id,
                _stamp(start),
                _stamp(end),
                _stamp(datetime.fromisoformat(source.committed_at)),
            )
        ],
    )
    _csv(path / "regional_daily_activity.csv", DailyActivity._fields, release.activity)


def _write_project(
    output: Path, release: GoldRelease, source: ManifestInput, audit: dict[str, int], silver_rejections: int
) -> None:
    """Stage all local imports and definitions before exposing the project."""
    if output.exists():
        raise ExportError("output already exists; choose a new private project path")
    output.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=output.parent, prefix="bi-") as temporary:
        project = Path(temporary) / "project"
        files = project / "tables"
        files.mkdir(parents=True)
        export_gold(release, source, files)
        shutil.copy2(_PROJECT / "SeismoScope.pbip", project)
        for folder in ("SeismoScope.Report", "SeismoScope.SemanticModel"):
            shutil.copytree(
                _PROJECT / folder, project / folder, ignore=shutil.ignore_patterns(".pbi", "*.pbix", "*.abf")
            )
        model = project / "SeismoScope.SemanticModel" / "model.bim"
        definition = json.loads(model.read_text(encoding="utf-8"))
        [query] = [expr for expr in definition["model"]["expressions"] if expr["name"] == "LocalDataRoot"]
        path = str(output / "tables").replace('"', '""')
        query["expression"] = f'"{path}" meta [IsParameterQuery=true, Type="Text", IsParameterQueryRequired=true]'
        model.write_text(json.dumps(definition, indent=2) + "\n", encoding="utf-8")
        metadata = {
            "release_id": release.release_id,
            "grid_version": release.metadata.grid_version,
            "boundary_version": release.metadata.boundary_version,
            "silver_sha256": release.metadata.silver_sha256,
            "source_manifest_sha256": source.sha256,
            "batch_id": source.batch_id,
            "coverage": [source.start_inclusive, source.end_exclusive],
            "silver_rejections": silver_rejections,
            "reconciliation": audit,
            "tables_sha256": {
                file.name: hashlib.sha256(file.read_bytes()).hexdigest() for file in sorted(files.iterdir())
            },
        }
        (project / "export.json").write_text(json.dumps(metadata, indent=2) + "\n", encoding="utf-8")
        project.rename(output)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--snapshot-root", type=Path, required=True)
    parser.add_argument("--batch-id", required=True)
    parser.add_argument("--reference-root", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--resolution", type=int, choices=CANDIDATE_RESOLUTIONS, default=3)
    args = parser.parse_args(argv)
    try:
        storage = LocalStorage(args.snapshot_root)
        [source] = development_inputs(storage, [args.batch_id])
        snapshot = read_snapshot(storage, source.uri, expected_manifest_sha256=source.sha256)
        end = datetime.fromisoformat(source.end_exclusive)
        bounds = TimeWindow.from_datetimes(datetime.fromisoformat(source.start_inclusive), end)
        for observation in snapshot.observations:
            check_observation_bounds(observation, bounds)
        silver = project_silver(snapshot.observations)
        release = build_release(
            (active_event(row) for row in silver.current if row.event.is_active),
            load_references(args.reference_root),
            build_grid(args.resolution),
            date_end=(end - timedelta(microseconds=1)).date(),
        )
        audit = reconcile_gold(release)
        output: Path = args.output.resolve()
        _write_project(output, release, source, audit, len(silver.rejected))
    except (
        BronzeError,
        EdaError,
        ExportError,
        GeographyError,
        ManifestError,
        OSError,
        SilverError,
        StorageError,
        sqlite3.Error,
    ) as error:
        sys.stderr.write(f"Power BI export failed: {error}\n")
        return 1
    sys.stdout.write(
        f"Wrote {output / 'SeismoScope.pbip'} for {release.release_id} with {audit['fact_events']} events\n"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
