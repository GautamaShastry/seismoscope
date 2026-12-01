"""Local entry point for historical ingestion and offline verification."""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import re
import sys
import time
from collections.abc import Callable, Sequence
from dataclasses import asdict
from datetime import UTC, datetime
from pathlib import Path

from ingestion.backfill import extract_backfill, start_backfill
from ingestion.clients.usgs import USGSClient, USGSClientError
from ingestion.config import ConfigError, IngestionConfig
from ingestion.dispatch import DispatchCoordinator, DispatchError, LocalDispatcher
from ingestion.incremental import IncrementalCoordinator, IncrementalError
from ingestion.manifests import CommittedManifest, ManifestError, ManifestStore
from ingestion.partitioning import PartitionError
from ingestion.reconcile import CatalogReconciler, ReconciliationError
from ingestion.storage.base import StorageError
from ingestion.storage.local import LocalStorage

_DATE = r"[0-9]{4}-[0-9]{2}-[0-9]{2}"
_UTC_TIMESTAMP = re.compile(_DATE + r"T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]{1,3})?(?:Z|\+00:00)")
_DEFAULT_TIMEOUT_S = 900.0
_DEFAULT_OUTPUT = Path("data/raw-all-magnitudes")


def _parse_time(value: str) -> datetime:
    try:
        if re.fullmatch(_DATE, value):
            return datetime.fromisoformat(value).replace(tzinfo=UTC)
        if _UTC_TIMESTAMP.fullmatch(value):
            return datetime.fromisoformat(value)
    except ValueError:
        pass
    raise argparse.ArgumentTypeError("use YYYY-MM-DD or an explicit UTC timestamp to millisecond precision")


def _parse_timeout(value: str) -> float:
    try:
        seconds = float(value)
    except ValueError:
        seconds = 0
    if not math.isfinite(seconds) or seconds <= 0:
        raise argparse.ArgumentTypeError("timeout seconds must be positive and finite")
    return seconds


def _parse_args(argv: Sequence[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    backfill = commands.add_parser("backfill", help="start a historical extraction")
    backfill.add_argument("--start", type=_parse_time, help="inclusive UTC start")
    backfill.add_argument("--end", type=_parse_time, help="exclusive UTC cutoff")
    backfill.add_argument("--full-history", action="store_true", help="extract from 2000 to the frozen run start")
    backfill.add_argument("--code-version", help="code identifier (defaults to a SHA-256 of the ingestion sources)")
    resume = commands.add_parser("resume", help="continue a saved historical batch")
    incremental = commands.add_parser("incremental", help="run or recover local occurrence and revision extraction")
    incremental.add_argument("--backfill-batch-id", help="verified full-history backfill batch ID for initial cutover")
    incremental.add_argument("--code-version", help="code identifier (defaults to a SHA-256 of the ingestion sources)")
    incremental.add_argument(
        "--deletion-coverage",
        choices=("inclusive", "separate", "unresolved"),
        help="deletion policy for a new batch or a compatible retry (default: inclusive)",
    )
    reconcile = commands.add_parser("reconcile", help="compare weekly catalog IDs and preserve discrepancies")
    reconcile.add_argument("--baseline-batch-id", help="verified source batch (defaults to the daily checkpoint)")
    reconcile.add_argument("--code-version", help="code identifier (defaults to a SHA-256 of the ingestion sources)")
    dispatch = commands.add_parser("dispatch", help="recover committed incremental work with the local mock dispatcher")
    dispatch.add_argument("--batch-id", help="current batch or previously completed batch to inspect")
    dispatch.add_argument("--repair", action="store_true", help="authorize a retry or repair of a confirmed failure")
    verify = commands.add_parser("verify", help="verify a committed batch offline")
    for command in (resume, verify):
        command.add_argument("--batch-id", required=True)
    for command in (backfill, resume, incremental, reconcile, dispatch, verify):
        command.add_argument(
            "--output",
            type=Path,
            default=_DEFAULT_OUTPUT,
            help=f"local storage root (default: {_DEFAULT_OUTPUT.as_posix()})",
        )
    for command in (backfill, resume, incremental, reconcile):
        command.add_argument(
            "--timeout-seconds",
            type=_parse_timeout,
            default=_DEFAULT_TIMEOUT_S,
            help="per-invocation time budget (default: 900 seconds)",
        )
    args = parser.parse_args(argv)
    if args.command == "backfill":
        if args.full_history and (args.start is not None or args.end is not None):
            backfill.error("--full-history cannot be combined with --start or --end")
        if not args.full_history and (args.start is None or args.end is None):
            backfill.error("provide both --start and --end, or explicitly select --full-history")
    return args


def _source_version() -> str:
    root = Path(__file__).resolve().parent
    digest = hashlib.sha256()
    for path in sorted(root.rglob("*.py")):
        digest.update(path.relative_to(root).as_posix().encode("utf-8"))
        digest.update(b"\0")
        digest.update(hashlib.sha256(path.read_bytes()).digest())
    return f"sha256:{digest.hexdigest()}"


def _print_summary(manifest: CommittedManifest, *, pending_dispatch: bool | None = None) -> None:
    batch_id = manifest["batch_id"]
    summary: dict[str, object] = {
        "batch_id": batch_id,
        "status": manifest["status"],
        "manifest_path": f"control/committed/{batch_id}.json",
        "coverage": manifest["coverage"],
        "started_at": manifest["started_at"],
        "committed_at": manifest["committed_at"],
        "partition_count": len(manifest["partitions"]),
        "raw_record_count": manifest["raw_record_count"],
    }
    if "incremental" in manifest:
        summary["deletion_coverage"] = manifest["incremental"]["deletion_coverage"]
    if pending_dispatch is not None:
        summary["pending_dispatch"] = pending_dispatch
    sys.stdout.write(json.dumps(summary, sort_keys=True) + "\n")


def main(
    argv: Sequence[str] | None = None,
    *,
    utcnow: Callable[[], datetime] | None = None,
    monotonic: Callable[[], float] | None = None,
) -> int:
    args = _parse_args(argv)
    clock = utcnow or (lambda: datetime.now(UTC))
    timer = monotonic or time.monotonic
    try:
        storage = LocalStorage(args.output)
        runs = ManifestStore(storage, clock=clock, monotonic=timer)
        if args.command == "verify":
            _print_summary(runs.verify(args.batch_id))
            return 0
        if args.command == "dispatch":
            state = DispatchCoordinator(storage, LocalDispatcher(storage)).run(
                batch_id=args.batch_id,
                repair=args.repair,
            )
            sys.stdout.write(json.dumps(asdict(state), sort_keys=True) + "\n")
            return int(
                state.dispatch_status in {"failed", "rejected", "submission_unknown", "poll_unknown", "repair_unknown"}
            )
        deadline = timer() + args.timeout_seconds
        config = IngestionConfig()
        if args.command == "reconcile":
            runner = CatalogReconciler(
                storage,
                USGSClient(config=config, utcnow=clock, monotonic=timer),
                config,
                clock=clock,
                monotonic=timer,
            )
            report = runner.run(
                code_version=args.code_version if args.code_version is not None else _source_version(),
                baseline_batch_id=args.baseline_batch_id,
                deadline=deadline,
            )
            anchor = report["anchor_batch_id"]
            run_id = report["run_id"]
            summary = {
                "run_id": run_id,
                "status": report["status"],
                "report_path": f"control/reconciliation/committed/{anchor}/{run_id}.json",
                "coverage": report["scans"],
                "discrepancy_count": len(report["discrepancies"]),
                "unresolved_count": report["unresolved_count"],
            }
            sys.stdout.write(json.dumps(summary, sort_keys=True) + "\n")
            return 0
        if args.command == "incremental":
            coordinator = IncrementalCoordinator(
                storage,
                USGSClient(config=config, utcnow=clock, monotonic=timer),
                config,
                clock=clock,
                monotonic=timer,
            )
            manifest = coordinator.run(
                code_version=args.code_version if args.code_version is not None else _source_version(),
                backfill_batch_id=args.backfill_batch_id,
                deletion_coverage=args.deletion_coverage,
                deadline=deadline,
            )
            _print_summary(manifest, pending_dispatch=True)
            return 0
        if args.command == "backfill":
            batch_id = start_backfill(
                runs,
                config,
                started_at=clock(),
                start=args.start,
                end=args.end,
                code_version=args.code_version if args.code_version is not None else _source_version(),
            )
            sys.stderr.write(f"batch_id={batch_id}\n")
            sys.stderr.flush()
        else:
            batch_id = args.batch_id
        client = USGSClient(config=config, utcnow=clock, monotonic=timer)
        _print_summary(extract_backfill(runs, client, config, batch_id, deadline=deadline))
    except FileNotFoundError:
        sys.stderr.write("error: run data or committed manifest is missing under --output\n")
        return 1
    except (
        ConfigError,
        DispatchError,
        IncrementalError,
        ManifestError,
        PartitionError,
        ReconciliationError,
        StorageError,
        USGSClientError,
    ) as exc:
        sys.stderr.write(f"error: {exc}\n")
        return 1
    except OSError:
        sys.stderr.write("error: local filesystem operation failed\n")
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
