"""Reconciliation integration tests with synthetic USGS responses."""

from __future__ import annotations

import hashlib
import io
import json
import unittest
from contextlib import redirect_stdout
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any
from unittest.mock import patch

from requests import Response

from ingestion.backfill import extract_backfill, start_backfill
from ingestion.cli import main
from ingestion.clients.usgs import DeadlineExceededError, UnexpectedStatusError, USGSClient
from ingestion.config import IngestionConfig
from ingestion.manifests import ManifestStore
from ingestion.reconcile import CatalogReconciler, ReconciliationError
from ingestion.storage.local import LocalStorage
from tests.ingestion.test_incremental import RevisionCatalog, event
from tests.ingestion.test_partitioning import ms, response

START = datetime(2024, 1, 1, tzinfo=UTC)
BASELINE = datetime(2024, 6, 10, tzinfo=UTC)
WEEK = datetime(2024, 6, 17, tzinfo=UTC)
NEXT = datetime(2024, 6, 24, tzinfo=UTC)


def feature(
    eid: str,
    *,
    month: int = 5,
    aliases: str = "",
    status: str = "reviewed",
    lon: float = -119.0,
) -> dict[str, Any]:
    item = event(eid, ms(2024, month, 5), ms(2024, month, 6), 3.4, status=status)
    item["properties"]["ids"] = aliases
    item["geometry"]["coordinates"][0] = lon
    return item


def detail(item: dict[str, Any]) -> bytes:
    return (json.dumps(item, indent=2) + "\n").encode()


class DetailCatalog(RevisionCatalog):
    def __init__(
        self,
        features: list[dict[str, Any]],
        details: dict[tuple[str, bool], tuple[int, bytes]] | None = None,
        *,
        fail_historical: bool = False,
    ) -> None:
        super().__init__(features)
        self.details = details or {}
        self.detail_calls: list[dict[str, str]] = []
        self.fail_historical = fail_historical

    def get(self, url: str, *, params: dict[str, str], **kwargs: Any) -> Response:
        if "eventid" in params:
            self.detail_calls.append(params)
            return response(*self.details.get((params["eventid"], params.get("includedeleted") == "true"), (404, b"")))
        if self.fail_historical and url.endswith("/query") and params["starttime"].startswith("2024-01"):
            return response(400)
        return super().get(url, params=params, **kwargs)


class ReconciliationTests(unittest.TestCase):
    def setUp(self) -> None:
        root = TemporaryDirectory()
        self.addCleanup(root.cleanup)
        self.root = Path(root.name)
        self.storage = LocalStorage(self.root)
        self.config = IngestionConfig(historical_start=START)

    def baseline(self, items: list[dict[str, Any]]) -> str:
        runs = ManifestStore(self.storage, clock=lambda: BASELINE)
        batch = start_backfill(
            runs,
            self.config,
            started_at=BASELINE,
            start=None,
            end=None,
            code_version="fixture",
        )
        extract_backfill(
            runs,
            USGSClient(RevisionCatalog(items), config=self.config),
            self.config,
            batch,
            deadline=float("inf"),
        )
        return batch

    def reconciler(self, source: DetailCatalog, now: datetime = WEEK) -> CatalogReconciler:
        client = USGSClient(source, config=self.config, utcnow=lambda: now, sleep=lambda _: None)
        return CatalogReconciler(self.storage, client, self.config, clock=lambda: now)

    def test_exact_lookup_preserves_provenance_and_does_not_infer_deletion(self) -> None:
        known = ["present", "moved", "missing", "by-status", "by-409", "alias-old", "alias-conflict", "retry"]
        anchor = self.baseline([feature(eid) for eid in known])
        moved = detail(feature("moved", lon=-113.9))
        deleted = detail(feature("by-409", status="deleted"))
        source = DetailCatalog(
            [
                feature("present"),
                feature("preferred", aliases=",preferred,alias-old,"),
                feature("competing", aliases=",competing,alias-conflict,"),
            ],
            {
                ("moved", False): (200, moved),
                ("missing", False): (404, b"Source has no result"),
                ("by-status", False): (200, detail(feature("by-status", status="deleted"))),
                ("by-409", False): (409, b"Documented source conflict"),
                ("by-409", True): (200, deleted),
                ("alias-old", False): (200, detail(feature("preferred", aliases=",preferred,alias-old,"))),
                ("alias-conflict", False): (200, detail(feature("different", aliases=",different,alias-conflict,"))),
                ("retry", False): (503, b"service unavailable"),
            },
        )
        report = self.reconciler(source).run(baseline_batch_id=anchor, code_version="fixture")
        issues = {item["event_id"]: item for item in report["discrepancies"]}
        self.assertEqual(
            {eid: item["classification"] for eid, item in issues.items()},
            {
                "moved": "moved_out",
                "missing": "unresolved",
                "by-status": "deleted",
                "by-409": "deleted",
                "alias-old": "alias_merge",
                "alias-conflict": "alias_conflict",
                "retry": "lookup_failed",
            },
        )
        self.assertEqual(issues["alias-old"]["preferred_id"], "preferred")
        self.assertEqual(
            {claim["preferred_id"] for claim in issues["alias-conflict"]["alias_claims"]},
            {"competing", "different"},
        )
        self.assertEqual(issues["missing"]["details"][0]["http_status"], 404)
        self.assertEqual(issues["retry"]["lookup_error"]["attempts"], 5)
        self.assertEqual(issues["moved"]["baseline"][0]["batch_id"], anchor)
        artifact = issues["moved"]["details"][0]
        self.assertEqual(self.storage.read(artifact["path"]), moved)
        self.assertEqual(artifact["sha256"], hashlib.sha256(moved).hexdigest())
        self.assertEqual(self.storage.read(issues["by-409"]["details"][1]["path"]), deleted)
        self.assertTrue(all(set(p) <= {"eventid", "format", "includedeleted"} for p in source.detail_calls))
        self.assertFalse((self.root / "control/checkpoint.json").exists())
        self.assertEqual(report["unresolved_count"], 3)

    def test_all_magnitude_reconciliation_rejects_a_filtered_baseline(self) -> None:
        anchor = self.baseline([])
        self.config = replace(self.config, historical_min_magnitude=None)
        source = DetailCatalog([])
        with self.assertRaisesRegex(ReconciliationError, "baseline backfill does not match"):
            self.reconciler(source).run(baseline_batch_id=anchor, code_version="fixture")
        self.assertEqual(source.query_calls, [])

    def test_exact_lookup_keeps_small_and_missing_magnitudes_in_scope(self) -> None:
        self.config = replace(self.config, historical_min_magnitude=None)
        anchor = self.baseline([feature("small"), feature("missing-magnitude")])
        small = feature("small")
        small["properties"]["mag"] = -0.5
        missing = feature("missing-magnitude")
        missing["properties"]["mag"] = None
        source = DetailCatalog(
            [],
            {
                ("small", False): (200, detail(small)),
                ("missing-magnitude", False): (200, detail(missing)),
            },
        )
        report = self.reconciler(source).run(baseline_batch_id=anchor, code_version="fixture")
        self.assertEqual(len(report["discrepancies"]), 2)
        for issue in report["discrepancies"]:
            self.assertEqual(issue["classification"], "unresolved")
            self.assertEqual(issue["reason"], "exact lookup found an in-scope event absent from scan")

    def test_weekly_replay_and_historical_rotation_track_coverage(self) -> None:
        anchor = self.baseline([feature("historical", month=1)])
        first_source = DetailCatalog([feature("historical", month=1)])
        report = self.reconciler(first_source).run(baseline_batch_id=anchor, code_version="fixture")
        self.assertEqual(report["scans"]["recent"]["coverage"]["start_inclusive"], "2024-03-19T00:00:00.000Z")
        self.assertEqual(report["scans"]["recent"]["compared_through"], "2024-06-10T00:00:00.000Z")
        self.assertEqual(report["scans"]["historical"]["coverage"]["start_inclusive"], "2024-01-01T00:00:00.000Z")
        self.assertEqual(report["scans"]["historical"]["known_ids"], 1)
        unused = DetailCatalog([])
        self.assertEqual(self.reconciler(unused).run(baseline_batch_id=anchor, code_version="other"), report)
        self.assertEqual(unused.query_calls, [])
        second = self.reconciler(unused, NEXT).run(baseline_batch_id=anchor, code_version="other")
        self.assertEqual(second["scans"]["historical"]["coverage"]["start_inclusive"], "2024-02-01T00:00:00.000Z")

    def test_prior_reconciliation_only_id_is_still_investigated_when_it_disappears(self) -> None:
        anchor = self.baseline([])
        first = self.reconciler(DetailCatalog([feature("first-seen-in-scan")])).run(
            baseline_batch_id=anchor,
            code_version="fixture",
        )
        missing = DetailCatalog([])
        second = self.reconciler(missing, NEXT).run(baseline_batch_id=anchor, code_version="fixture")
        [issue] = second["discrepancies"]
        self.assertEqual(issue["event_id"], "first-seen-in-scan")
        self.assertEqual(issue["classification"], "unresolved")
        self.assertEqual(issue["baseline"][0]["batch_id"], first["scans"]["recent"]["batch_id"])
        self.assertEqual([call["eventid"] for call in missing.detail_calls], ["first-seen-in-scan"])

    def test_retry_reuses_completed_scan_and_does_not_mark_partial_coverage(self) -> None:
        anchor = self.baseline([])
        with self.assertRaises(UnexpectedStatusError):
            self.reconciler(DetailCatalog([], fail_historical=True)).run(
                baseline_batch_id=anchor, code_version="fixture"
            )
        self.assertEqual(self.storage.list("control/reconciliation/committed/"), [])
        source = DetailCatalog([])
        report = self.reconciler(source, datetime(2024, 6, 20, tzinfo=UTC)).run(
            baseline_batch_id=anchor,
            code_version="later",
        )
        self.assertEqual([p["starttime"] for p in source.query_calls], ["2024-01-01T00:00:00.000"])
        self.assertEqual(report["cutoff"], "2024-06-17T00:00:00.000Z")
        self.assertEqual(report["code_version"], "fixture")

    def test_replay_verifies_raw_detail_bytes(self) -> None:
        anchor = self.baseline([feature("moved")])
        source = DetailCatalog([], {("moved", False): (200, detail(feature("moved", lon=-113.0)))})
        report = self.reconciler(source).run(baseline_batch_id=anchor, code_version="fixture")
        key = report["discrepancies"][0]["details"][0]["path"]
        (self.root / key).write_bytes(b"tampered")
        with self.assertRaises(ReconciliationError):
            self.reconciler(DetailCatalog([])).run(baseline_batch_id=anchor, code_version="fixture")

    def test_missing_scan_manifest_does_not_restart_a_committed_comparison(self) -> None:
        anchor = self.baseline([])
        report = self.reconciler(DetailCatalog([])).run(baseline_batch_id=anchor, code_version="fixture")
        child = self.root / f"control/committed/{report['scans']['recent']['batch_id']}.json"
        child.unlink()
        source = DetailCatalog([])
        with self.assertRaises(ReconciliationError):
            self.reconciler(source).run(baseline_batch_id=anchor, code_version="fixture")
        self.assertFalse(child.exists())
        self.assertEqual(source.query_calls, [])

    def test_cli_reconcile_returns_coverage_and_receipt_path(self) -> None:
        anchor = self.baseline([])
        source = DetailCatalog([])
        out = io.StringIO()
        with (
            redirect_stdout(out),
            patch("ingestion.cli.IngestionConfig", return_value=self.config),
            patch("ingestion.cli.USGSClient", return_value=USGSClient(source, config=self.config, utcnow=lambda: WEEK)),
        ):
            code = main(
                ["reconcile", "--output", str(self.root), "--baseline-batch-id", anchor, "--code-version", "fixture"],
                utcnow=lambda: WEEK,
            )
        self.assertEqual(code, 0)
        result = json.loads(out.getvalue())
        self.assertEqual(result["unresolved_count"], 0)
        self.assertEqual(set(result["coverage"]), {"recent", "historical"})
        self.assertTrue((self.root / result["report_path"]).is_file())

    def test_deadline_retry_in_next_week_reuses_completed_exact_lookups(self) -> None:
        anchor = self.baseline([feature("first"), feature("second")])
        tick = [0.0]

        class TimedCatalog(DetailCatalog):
            def get(self, url: str, *, params: dict[str, str], **kwargs: Any) -> Response:
                if params.get("eventid") == "second":
                    tick[0] = 2.0
                return super().get(url, params=params, **kwargs)

        initial = TimedCatalog([])
        client = USGSClient(initial, config=self.config, monotonic=lambda: tick[0])
        reconciler = CatalogReconciler(
            self.storage,
            client,
            self.config,
            clock=lambda: WEEK,
            monotonic=lambda: tick[0],
        )
        with self.assertRaises(DeadlineExceededError):
            reconciler.run(baseline_batch_id=anchor, code_version="fixture", deadline=1.0)
        self.assertEqual(self.storage.list("control/reconciliation/committed/"), [])
        self.assertEqual([p["eventid"] for p in initial.detail_calls], ["first", "second"])
        source = DetailCatalog([])
        result = self.reconciler(source, NEXT).run(baseline_batch_id=anchor, code_version="later")
        self.assertEqual(result["cutoff"], "2024-06-17T00:00:00.000Z")
        self.assertEqual([p["eventid"] for p in source.detail_calls], ["second"])
        self.assertEqual(result["unresolved_count"], 2)

    def test_replay_rejects_404_relabelled_as_deleted(self) -> None:
        anchor = self.baseline([feature("missing")])
        runner = self.reconciler(DetailCatalog([]))
        report = runner.run(baseline_batch_id=anchor, code_version="fixture")
        path = self.root / f"control/reconciliation/committed/{anchor}/{report['run_id']}.json"
        report["discrepancies"][0]["classification"] = "deleted"
        report["unresolved_count"] = 0
        path.write_bytes(json.dumps(report).encode())
        with self.assertRaises(ReconciliationError):
            runner.run(baseline_batch_id=anchor, code_version="fixture")
