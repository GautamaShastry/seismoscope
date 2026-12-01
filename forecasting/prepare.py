"""Prepare a private H3 catalog from locally committed development backfills."""

from __future__ import annotations

import argparse
import json
import sqlite3
import sys
from collections.abc import Iterable
from contextlib import closing
from dataclasses import asdict
from datetime import datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import TextIO

from ingestion.manifests import ManifestError
from ingestion.storage.base import Storage, StorageError
from ingestion.storage.local import LocalStorage
from seismoscope_bronze.source import BronzeError
from seismoscope_eda.catalog import project_development
from seismoscope_eda.profile import ManifestInput, active_event, development_inputs
from seismoscope_eda.windows import EdaError, Span, combine_coverage
from seismoscope_gold.geography import GeographyError, Grid, build_grid
from seismoscope_silver.catalog import SilverError

_RESOLUTION = 3
_MINIMUM_KNOWN_MAGNITUDE = 3.0
_CATALOG_SEMANTICS = "retrospective_available_revised_catalog"


def _stage_events(
    database: sqlite3.Connection,
    storage: Storage,
    inputs: tuple[ManifestInput, ...],
    coverage: tuple[Span, ...],
    grid: Grid,
    scratch: Path,
) -> tuple[int, int]:
    database.execute("CREATE TABLE events (cell_id TEXT, occurred_at TEXT, magnitude REAL, depth_km REAL)")
    database.execute("CREATE INDEX events_by_cell ON events (cell_id, occurred_at, magnitude, depth_km)")
    active, rejected = 0, 0
    for projection in project_development(storage, inputs, scratch, compress_scratch=True):
        rejected += len(projection.rejected)
        for row in projection.current:
            if not row.event.is_active:
                continue
            active += 1
            event = active_event(row)
            if not any(span.start <= event.occurred_at < span.end for span in coverage):
                raise EdaError("active event occurs outside the verified development acquisition")
            if event.magnitude is None or event.magnitude >= _MINIMUM_KNOWN_MAGNITUDE:
                database.execute(
                    "INSERT INTO events VALUES (?, ?, ?, ?)",
                    (
                        grid.assign(event.longitude, event.latitude),
                        event.occurred_at.isoformat(timespec="milliseconds"),
                        event.magnitude,
                        event.depth_km,
                    ),
                )
    return active, rejected


def _json(value: object) -> str:
    return json.dumps(value, allow_nan=False, separators=(",", ":"))


def _write_catalog(output: TextIO, metadata: dict[str, object], grid: Grid, database: sqlite3.Connection) -> None:
    output.write("{\n")
    for key, value in metadata.items():
        output.write(f"{_json(key)}:{_json(value)},\n")
    output.write('"cells":{\n')
    cell_prefix = ""
    for cell_id, cell in sorted(grid.cells.items()):
        output.write(f'{cell_prefix}{_json(cell_id)}:{{"area_km2":{_json(cell.clipped_area_km2)},"events":[')
        event_prefix = ""
        for event in database.execute(
            "SELECT occurred_at, magnitude, depth_km FROM events "
            "WHERE cell_id = ? ORDER BY occurred_at, magnitude, depth_km",
            (cell_id,),
        ):
            output.write(event_prefix + _json(event))
            event_prefix = ","
        output.write("]}")
        cell_prefix = ",\n"
    output.write("\n}}\n")


def prepare_catalog(storage: Storage, batch_ids: Iterable[str], output: Path) -> tuple[int, int]:
    """Verify the inputs and replace the catalog only after the complete JSON is written."""
    inputs = development_inputs(storage, batch_ids)
    coverage = combine_coverage(
        Span(datetime.fromisoformat(item.start_inclusive), datetime.fromisoformat(item.end_exclusive))
        for item in inputs
    )
    grid = build_grid(_RESOLUTION)
    output.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=output.parent, prefix="forecast-") as temporary:
        scratch = Path(temporary)
        staged = scratch / "catalog.json"
        with closing(sqlite3.connect(scratch / "events.sqlite")) as database:
            with database:
                active, rejected = _stage_events(database, storage, inputs, coverage, grid, scratch)
            metadata = {
                "schema_version": "1.0.0",
                "catalog_semantics": _CATALOG_SEMANTICS,
                "manifest_inputs": [asdict(item) for item in inputs],
                "coverage": [(span.start.isoformat(), span.end.isoformat()) for span in coverage],
                "resolution": grid.resolution,
                "grid_version": grid.version,
                "active_events": active,
                "rejected_observations": rejected,
                "minimum_known_magnitude": _MINIMUM_KNOWN_MAGNITUDE,
            }
            with staged.open("w", encoding="utf-8", newline="\n") as target:
                _write_catalog(target, metadata, grid, database)
        staged.replace(output)
    return active, rejected


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--snapshot-root", type=Path, required=True)
    parser.add_argument("--batch-id", action="append", required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args(argv)
    try:
        active, rejected = prepare_catalog(LocalStorage(args.snapshot_root), args.batch_id, args.output)
    except (
        BronzeError,
        EdaError,
        GeographyError,
        ManifestError,
        OSError,
        SilverError,
        StorageError,
        sqlite3.Error,
    ) as error:
        sys.stderr.write(f"Catalog preparation failed: {error}\n")
        return 1
    sys.stdout.write(f"Prepared the development catalog from {active} active events and {rejected} rejections\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
