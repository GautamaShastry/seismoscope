"""Write a deterministic development-only EDA profile to local storage."""

from __future__ import annotations

import argparse
import json
import sys
from dataclasses import asdict
from pathlib import Path
from tempfile import TemporaryDirectory

from ingestion.manifests import ManifestError
from ingestion.storage.base import StorageError
from ingestion.storage.local import LocalStorage
from seismoscope_bronze.source import BronzeError
from seismoscope_eda.profile import build_report
from seismoscope_eda.study import build_study
from seismoscope_eda.windows import EdaError
from seismoscope_gold.geography import GeographyError
from seismoscope_gold.references import load_references
from seismoscope_silver.catalog import SilverError


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--snapshot-root", type=Path, required=True)
    parser.add_argument("--batch-id", action="append", required=True, help="committed development occurrence backfill")
    parser.add_argument("--reference-root", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True, help="private local JSON report path")
    parser.add_argument("--study", action="store_true", help="run the bounded-memory development study")
    args = parser.parse_args(argv)
    try:
        destination: Path = args.output.resolve()
        destination.parent.mkdir(parents=True, exist_ok=True)
        storage = LocalStorage(args.snapshot_root)
        geography = load_references(args.reference_root)
        report = (
            build_study(storage, args.batch_id, geography, destination.parent)
            if args.study
            else build_report(storage, args.batch_id, geography)
        )
        with TemporaryDirectory(dir=destination.parent) as tmp:
            payload = Path(tmp) / "report.json"
            payload.write_text(
                json.dumps(asdict(report), sort_keys=True, separators=(",", ":"), allow_nan=False) + "\n",
                encoding="utf-8",
            )
            payload.replace(destination)
    except (BronzeError, EdaError, GeographyError, ManifestError, OSError, SilverError, StorageError) as error:
        sys.stderr.write(f"EDA profile failed: {error}\n")
        return 1
    sys.stdout.write(f"Wrote development profile to {destination}\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
