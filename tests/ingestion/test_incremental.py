"""Incremental ingestion with synthetic USGS responses and real local storage."""

from __future__ import annotations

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
from ingestion.clients.usgs import UnexpectedStatusError, USGSClient
from ingestion.config import IngestionConfig, StudyArea
from ingestion.incremental import CHECKPOINT_KEY, IncrementalCoordinator, IncrementalError
from ingestion.manifests import CommittedManifest, ManifestError, ManifestStore
from ingestion.storage.base import StorageError, VersionConflictError
from ingestion.storage.local import LocalStorage
from tests.ingestion.test_partitioning import SyntheticCatalogSession, ms, parse_api_time, response

T0 = datetime(2024, 1, 10, tzinfo=UTC)
C = datetime(2024, 1, 12, tzinfo=UTC)
NEXT = datetime(2024, 1, 13, tzinfo=UTC)
CATALOG_START = datetime(2024, 1, 1, tzinfo=UTC)


def event(
    event_id: str,
    occurred: int,
    updated: int,
    magnitude: float | None,
    event_type: str = "earthquake",
    status: str = "reviewed",
) -> dict[str, Any]:
    return {
        "type": "Feature",
        "id": event_id,
        "properties": {"time": occurred, "updated": updated, "mag": magnitude, "type": event_type, "status": status},
        "geometry": {"type": "Point", "coordinates": [-119.0, 34.0, 4.0]},
    }


class RevisionCatalog(SyntheticCatalogSession):
    def __init__(self, features: list[dict[str, Any]], *, fail_revision: bool = False) -> None:
        super().__init__([])
        self.features = features
        self.fail_revision = fail_revision

    def get(self, url: str, *, params: dict[str, str], **kwargs: Any) -> Response:
        start, end = parse_api_time(params["starttime"]), parse_api_time(params["endtime"])
        selected = []
        for feature in self.features:
            p = feature["properties"]
            if not start <= p["time"] <= end:
                continue
            if "updatedafter" in params and p["updated"] <= parse_api_time(params["updatedafter"]):
                continue
            if "minmagnitude" in params and (p["mag"] is None or p["mag"] < float(params["minmagnitude"])):
                continue
            if "eventtype" in params and p["type"] != params["eventtype"]:
                continue
            deleted = p["status"] == "deleted"
            if params.get("includedeleted") == "only" and not deleted:
                continue
            if "includedeleted" not in params and deleted:
                continue
            selected.append(feature)
        if url.endswith("/count"):
            self.count_calls.append(params)
            return response(200, json.dumps({"count": len(selected)}).encode())
        self.query_calls.append(params)
        if self.fail_revision and "updatedafter" in params:
            return response(400, b"synthetic failure")
        body = {"type": "FeatureCollection", "features": selected}
        return response(200, json.dumps(body, indent=2).encode())


class IncrementalTests(unittest.TestCase):
    def setUp(self) -> None:
        root = TemporaryDirectory()
        self.addCleanup(root.cleanup)
        self.output = Path(root.name)
        self.store = LocalStorage(self.output)
        self.config = IngestionConfig(historical_start=CATALOG_START)
        self.runs = ManifestStore(self.store, clock=lambda: T0)
        self.backfill = self.commit_backfill(self.config)

    def commit_backfill(self, config: IngestionConfig) -> str:
        batch = start_backfill(self.runs, config, started_at=T0, start=None, end=None, code_version="fixture")
        extract_backfill(
            self.runs,
            USGSClient(RevisionCatalog([]), config=config),
            config,
            batch,
            deadline=float("inf"),
        )
        return batch

    def coordinator(self, source: RevisionCatalog, cutoff: datetime = C) -> IncrementalCoordinator:
        return IncrementalCoordinator(
            self.store,
            USGSClient(source, config=self.config, utcnow=lambda: cutoff),
            self.config,
            clock=lambda: cutoff,
        )

    def checkpoint(self) -> dict[str, Any]:
        document: dict[str, Any] = json.loads(self.store.read(CHECKPOINT_KEY))
        return document

    def observations(self, manifest: CommittedManifest, stream: str) -> dict[str, dict[str, Any]]:
        features: dict[str, dict[str, Any]] = {}
        for partition in manifest["partitions"]:
            if partition["mode"] == stream:
                data = json.loads(self.store.read(partition["path"]))
                for item in data["features"]:
                    features[item["id"]] = item["properties"]
        return features

    def test_cutover_captures_late_arrivals_and_unfiltered_revisions(self) -> None:
        source = RevisionCatalog(
            [
                event("old-type-change", ms(2024, 1, 2), ms(2024, 1, 11), 1.2, "quarry blast"),
                event("new-arrival", ms(2024, 1, 10), ms(2024, 1, 10), 3.1),
                event("late-update", ms(2024, 1, 3), ms(2024, 1, 12, 1), 1.0),
                event("tombstone", ms(2024, 1, 4), ms(2024, 1, 11), 2.1, status="deleted"),
                event("outside-cutoff", ms(2024, 1, 12), ms(2024, 1, 12, 1), 3.0),
            ]
        )
        result = self.coordinator(source).run(code_version="fixture", backfill_batch_id=self.backfill)
        self.assertEqual(result, self.runs.verify(result["batch_id"]))
        self.assertEqual(result["started_at"], "2024-01-12T00:00:00.000Z")
        occurrence, revision = source.query_calls
        self.assertEqual(occurrence["starttime"], "2024-01-03T00:00:00.000")
        self.assertNotIn("minmagnitude", occurrence)
        self.assertEqual(occurrence["eventtype"], "earthquake")
        self.assertEqual(revision["starttime"], "2024-01-01T00:00:00.000")
        self.assertEqual(revision["updatedafter"], "2024-01-07T00:00:00.000")
        self.assertEqual(revision["endtime"], "2024-01-11T23:59:59.999")
        self.assertEqual(revision["includedeleted"], "true")
        self.assertNotIn("minmagnitude", revision)
        self.assertNotIn("eventtype", revision)
        self.assertEqual(len(source.count_calls), 1)
        self.assertEqual(set(self.observations(result, "occurrence")), {"late-update", "new-arrival"})
        revisions = self.observations(result, "revision")
        self.assertEqual(set(revisions), {"old-type-change", "new-arrival", "late-update", "tombstone"})
        self.assertGreater(revisions["late-update"]["updated"], ms(2024, 1, 12))
        self.assertEqual(result["raw_record_count"], 6)
        checkpoint = self.checkpoint()
        self.assertEqual(checkpoint["occurrence_watermark"], result["started_at"])
        self.assertEqual(checkpoint["revision_watermark"], result["started_at"])
        self.assertEqual(checkpoint["last_batch_id"], result["batch_id"])
        self.assertEqual(checkpoint["manifest_uri"], f"control/committed/{result['batch_id']}.json")
        self.assertTrue(checkpoint["pending_dispatch"])

        replay = RevisionCatalog([])
        self.assertEqual(self.coordinator(replay, NEXT).run(code_version="later"), result)
        self.assertEqual(replay.query_calls, [])
        self.assertEqual(self.checkpoint(), checkpoint)

    def test_partial_stream_cannot_commit_and_retry_keeps_the_original_cutoff(self) -> None:
        bad = RevisionCatalog([], fail_revision=True)
        with self.assertRaises(UnexpectedStatusError):
            self.coordinator(bad).run(code_version="fixture", backfill_batch_id=self.backfill)
        self.assertEqual(self.store.list("control/committed/"), [f"control/committed/{self.backfill}.json"])
        with self.assertRaises(FileNotFoundError):
            self.checkpoint()
        good = RevisionCatalog([])
        result = self.coordinator(good, NEXT).run(code_version="later", backfill_batch_id=self.backfill)
        self.assertEqual([p["updatedafter"] for p in good.query_calls], ["2024-01-07T00:00:00.000"])
        self.assertEqual(result["started_at"], "2024-01-12T00:00:00.000Z")
        self.assertEqual(result["code_version"], "fixture")

    def test_recovers_an_orphan_commit_without_another_source_request(self) -> None:
        cas = self.store.compare_and_set

        def interrupt(key: str, version: str | None, doc: dict[str, object]) -> str:
            if key == CHECKPOINT_KEY:
                raise StorageError("interrupted before checkpoint")
            return cas(key, version, doc)

        with patch.object(self.store, "compare_and_set", side_effect=interrupt), self.assertRaises(StorageError):
            self.coordinator(RevisionCatalog([])).run(code_version="fixture", backfill_batch_id=self.backfill)
        orphan = next(key for key in self.store.list("control/committed/") if self.backfill not in key)
        source = RevisionCatalog([])
        another_backfill = start_backfill(
            self.runs, self.config, started_at=T0, start=None, end=None, code_version="another"
        )
        extract_backfill(
            self.runs,
            USGSClient(RevisionCatalog([]), config=self.config),
            self.config,
            another_backfill,
            deadline=float("inf"),
        )
        with self.assertRaises(IncrementalError):
            self.coordinator(source, NEXT).run(code_version="later", backfill_batch_id=another_backfill)
        recovered = self.coordinator(source, NEXT).run(code_version="later")
        self.assertEqual(orphan, f"control/committed/{recovered['batch_id']}.json")
        self.assertEqual(source.query_calls, [])
        self.assertEqual(self.checkpoint()["revision_watermark"], "2024-01-12T00:00:00.000Z")

    def test_stale_checkpoint_cannot_advance_to_a_new_batch(self) -> None:
        self.coordinator(RevisionCatalog([])).run(code_version="fixture", backfill_batch_id=self.backfill)
        acknowledged = self.checkpoint()
        version = acknowledged.pop("version")
        acknowledged["pending_dispatch"] = False
        self.store.compare_and_set(CHECKPOINT_KEY, version, acknowledged)
        cas = self.store.compare_and_set

        def contend(key: str, version: str | None, doc: dict[str, object]) -> str:
            if key == CHECKPOINT_KEY:
                cas(key, version, acknowledged)
            return cas(key, version, doc)

        with patch.object(self.store, "compare_and_set", side_effect=contend), self.assertRaises(VersionConflictError):
            self.coordinator(RevisionCatalog([]), NEXT).run(code_version="next")
        updated = self.checkpoint()
        updated.pop("version")
        self.assertEqual(updated, acknowledged)

    def test_daily_overlap_revisits_an_update_after_the_previous_cutoff(self) -> None:
        self.coordinator(RevisionCatalog([])).run(code_version="fixture", backfill_batch_id=self.backfill)
        checkpoint = self.checkpoint()
        version = checkpoint.pop("version")
        checkpoint["pending_dispatch"] = False
        self.store.compare_and_set(CHECKPOINT_KEY, version, checkpoint)
        source = RevisionCatalog([event("late-update", ms(2024, 1, 2), ms(2024, 1, 12, 1), 2.1)])
        result = self.coordinator(source, NEXT).run(code_version="next")
        occurrence, revision = source.query_calls
        self.assertEqual(occurrence["starttime"], "2024-01-05T00:00:00.000")
        self.assertEqual(revision["updatedafter"], "2024-01-09T00:00:00.000")
        self.assertIn("late-update", self.observations(result, "revision"))
        self.assertEqual(self.checkpoint()["revision_watermark"], "2024-01-13T00:00:00.000Z")

    def test_competing_coordinator_cannot_start_or_issue_http(self) -> None:
        source = RevisionCatalog([])
        with self.store.coordinator_lock(), self.assertRaises(StorageError):
            self.coordinator(source).run(code_version="fixture", backfill_batch_id=self.backfill)
        self.assertEqual(source.query_calls, [])

    def test_all_magnitude_cutover_requires_an_exact_match_and_keeps_small_events(self) -> None:
        legacy = self.commit_backfill(replace(self.config, historical_min_magnitude=2.5))
        self.assertEqual(self.runs.verify(legacy)["partitions"][0]["query_params"]["minmagnitude"], "2.5")
        source = RevisionCatalog([event("small", ms(2024, 1, 11), ms(2024, 1, 11), -0.3)])
        coordinator = self.coordinator(source)

        with self.assertRaisesRegex(IncrementalError, "backfill filters do not match"):
            coordinator.run(code_version="all-magnitude", backfill_batch_id=legacy)
        self.assertEqual(source.query_calls, [])
        self.assertFalse((self.output / CHECKPOINT_KEY).exists())

        baseline = self.runs.verify(self.backfill)
        self.assertNotIn("minmagnitude", baseline["partitions"][0]["query_params"])
        result = coordinator.run(code_version="all-magnitude", backfill_batch_id=self.backfill)
        self.assertEqual(self.runs.verify(result["batch_id"]), result)
        self.assertNotIn("minmagnitude", result["streams"]["occurrence"]["filter_params"])
        self.assertEqual(self.observations(result, "occurrence")["small"]["mag"], -0.3)
        self.assertEqual(self.checkpoint()["last_batch_id"], result["batch_id"])

    def test_default_rejects_a_legacy_checkpoint_before_dispatch_or_extraction(self) -> None:
        config = replace(self.config, historical_min_magnitude=2.5)
        legacy_batch = self.commit_backfill(config)
        legacy = IncrementalCoordinator(
            self.store, USGSClient(RevisionCatalog([]), config=config), config, clock=lambda: C
        )
        legacy.run(code_version="legacy", backfill_batch_id=legacy_batch)
        checkpoint = self.checkpoint()

        source = RevisionCatalog([])
        with self.assertRaisesRegex(IncrementalError, "historical scope differs from cutover"):
            self.coordinator(source, NEXT).run(code_version="all-magnitude")
        self.assertEqual((source.count_calls, source.query_calls), ([], []))
        self.assertEqual(self.checkpoint(), checkpoint)

    def test_requires_a_verified_full_backfill_for_cutover(self) -> None:
        sample = start_backfill(
            self.runs,
            self.config,
            started_at=T0,
            start=CATALOG_START,
            end=datetime(2024, 1, 2, tzinfo=UTC),
            code_version="fixture",
        )
        extract_backfill(
            self.runs,
            USGSClient(RevisionCatalog([]), config=self.config),
            self.config,
            sample,
            deadline=float("inf"),
        )
        source = RevisionCatalog([])
        with self.assertRaises(IncrementalError):
            self.coordinator(source).run(code_version="fixture", backfill_batch_id=sample)
        self.assertEqual(source.query_calls, [])
        with self.assertRaises(FileNotFoundError):
            self.checkpoint()

    def test_separate_fallback_requires_deleted_only_stream_before_commit(self) -> None:
        tombstone = event("tombstone", ms(2024, 1, 2), ms(2024, 1, 11), 1.2, status="deleted")

        class FailedDeletions(RevisionCatalog):
            def get(self, url: str, *, params: dict[str, str], **kwargs: Any) -> Response:
                if params.get("includedeleted") == "only":
                    return response(400)
                return super().get(url, params=params, **kwargs)

        with self.assertRaises(UnexpectedStatusError):
            self.coordinator(FailedDeletions([tombstone])).run(
                code_version="fixture",
                backfill_batch_id=self.backfill,
                deletion_coverage="separate",
            )
        self.assertEqual(self.store.list("control/committed/"), [f"control/committed/{self.backfill}.json"])
        with self.assertRaises(FileNotFoundError):
            self.checkpoint()
        source = RevisionCatalog([tombstone])
        result = self.coordinator(source, NEXT).run(code_version="later")
        self.assertEqual([query["includedeleted"] for query in source.query_calls], ["only"])
        self.assertEqual(result["incremental"]["deletion_coverage"], "separate")
        self.assertEqual(set(self.observations(result, "deletions")), {"tombstone"})

    def test_explicit_fallback_recovers_incompatible_revision_query_without_refetching_occurrences(self) -> None:
        with self.assertRaises(UnexpectedStatusError):
            self.coordinator(RevisionCatalog([], fail_revision=True)).run(
                code_version="fixture",
                backfill_batch_id=self.backfill,
            )
        tombstone = event("tombstone", ms(2024, 1, 2), ms(2024, 1, 11), 1.2, status="deleted")
        source = RevisionCatalog([tombstone])
        result = self.coordinator(source, NEXT).run(code_version="later", deletion_coverage="separate")
        self.assertEqual(result["started_at"], "2024-01-12T00:00:00.000Z")
        self.assertEqual(result["incremental"]["deletion_coverage"], "separate")
        self.assertEqual([p.get("includedeleted") for p in source.query_calls], [None, "only"])
        self.assertTrue(all(p["updatedafter"] == "2024-01-07T00:00:00.000" for p in source.query_calls))
        self.assertEqual(set(self.observations(result, "deletions")), {"tombstone"})

    def test_unresolved_deletion_policy_is_visible_in_cli_and_manifest(self) -> None:
        source = RevisionCatalog([])
        out = io.StringIO()
        with (
            redirect_stdout(out),
            patch("ingestion.cli.IngestionConfig", return_value=self.config),
            patch("ingestion.cli.USGSClient", return_value=USGSClient(source, config=self.config)),
        ):
            exit_code = main(
                [
                    "incremental",
                    "--backfill-batch-id",
                    self.backfill,
                    "--deletion-coverage",
                    "unresolved",
                    "--output",
                    str(self.output),
                    "--code-version",
                    "fixture",
                ],
                utcnow=lambda: C,
            )
        self.assertEqual(exit_code, 0)
        summary = json.loads(out.getvalue())
        self.assertTrue(summary["pending_dispatch"])
        self.assertEqual(summary["deletion_coverage"], "unresolved")
        self.assertNotIn("includedeleted", source.query_calls[-1])
        manifest = self.runs.verify(summary["batch_id"])
        self.assertEqual(manifest["incremental"]["deletion_coverage"], "unresolved")

    def test_verifier_rejects_commit_missing_a_required_stream(self) -> None:
        result = self.coordinator(RevisionCatalog([])).run(code_version="fixture", backfill_batch_id=self.backfill)
        result["partitions"] = [part for part in result["partitions"] if part["mode"] == "occurrence"]
        (self.output / f"control/committed/{result['batch_id']}.json").write_bytes(json.dumps(result).encode())
        with self.assertRaises(ManifestError):
            self.runs.verify(result["batch_id"])

    def test_change_in_scope_cannot_advance_an_existing_checkpoint(self) -> None:
        self.coordinator(RevisionCatalog([])).run(code_version="fixture", backfill_batch_id=self.backfill)
        acknowledged = self.checkpoint()
        version = acknowledged.pop("version")
        acknowledged["pending_dispatch"] = False
        self.store.compare_and_set(CHECKPOINT_KEY, version, acknowledged)
        config = replace(self.config, area=StudyArea(min_latitude=31.0))
        source = RevisionCatalog([])
        coordinator = IncrementalCoordinator(self.store, USGSClient(source, config=config), config, clock=lambda: NEXT)
        with self.assertRaises(IncrementalError):
            coordinator.run(code_version="wider-area")
        self.assertEqual(source.query_calls, [])
        updated = self.checkpoint()
        updated.pop("version")
        self.assertEqual(updated, acknowledged)

    def test_policy_change_cannot_discard_a_saved_revision_leaf(self) -> None:
        put_once = self.store.put_once

        def fail_commit(key: str, data: bytes) -> None:
            if key.startswith("control/committed/"):
                raise StorageError("interrupted before manifest")
            put_once(key, data)

        source = RevisionCatalog([event("old", ms(2024, 1, 2), ms(2024, 1, 11), 1.0)])
        with patch.object(self.store, "put_once", side_effect=fail_commit), self.assertRaises(StorageError):
            self.coordinator(source).run(code_version="fixture", backfill_batch_id=self.backfill)
        retry = RevisionCatalog([])
        with self.assertRaises(ManifestError):
            self.coordinator(retry, NEXT).run(code_version="later", deletion_coverage="unresolved")
        self.assertEqual(retry.query_calls, [])
        result = self.coordinator(retry, NEXT).run(code_version="later")
        self.assertEqual(retry.query_calls, [])
        self.assertIn("old", self.observations(result, "revision"))
