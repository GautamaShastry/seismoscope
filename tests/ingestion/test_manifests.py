"""Local filesystem integration with a mock HTTP source and synthetic payloads."""

import hashlib
import json
import subprocess
import sys
import unittest
from dataclasses import replace
from datetime import datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any
from unittest.mock import patch

import requests

from ingestion.clients.usgs import UnexpectedStatusError, USGSClient
from ingestion.config import IngestionConfig, QueryFilters
from ingestion.manifests import ManifestError, ManifestStore
from ingestion.partitioning import Partitioner, TimeWindow
from ingestion.storage.base import StorageError
from ingestion.storage.local import LocalStorage
from tests.ingestion.synthetic_fixtures import (
    SYNTHETIC_EMPTY_FEATURE_COLLECTION,
    SYNTHETIC_FEATURE_COLLECTION,
)
from tests.ingestion.test_partitioning import SyntheticCatalogSession, hist, ms, response


class ManifestTests(unittest.TestCase):
    def setUp(self) -> None:
        root = TemporaryDirectory()
        self.addCleanup(root.cleanup)
        self.root = Path(root.name)
        self.store = LocalStorage(self.root)
        self.runs = ManifestStore(self.store)
        self.january = TimeWindow(ms(2024, 1, 1), ms(2024, 2, 1))

    def test_committed_manifest_preserves_exact_bytes_and_both_empty_forms(self) -> None:
        class Session(SyntheticCatalogSession):
            def get(self, url: str, *, params: dict[str, str], **kwargs: Any) -> requests.Response:
                month = params["starttime"][5:7]
                if url.endswith("/count"):
                    return response(200, b'{"count":2}' if month == "01" else b'{"count":0}')
                if month == "01":
                    return response(200, SYNTHETIC_FEATURE_COLLECTION)
                if month == "02":
                    return response(200, SYNTHETIC_EMPTY_FEATURE_COLLECTION)
                return response(204)

        requested = TimeWindow(self.january.start_ms, ms(2024, 4, 1))
        batch = self.runs.start("backfill", requested, hist, code_version="test-code")
        self.assertEqual(self.store.list("control/committed/"), [])
        manifest = self.runs.extract(batch, Partitioner(USGSClient(Session([]))), hist)
        self.assertEqual(manifest["batch_id"], batch)
        self.assertEqual(manifest["status"], "complete")
        self.assertEqual(manifest["schema_version"], "1.0.0")
        self.assertEqual(manifest["source"], "USGS ComCat")
        self.assertEqual(manifest["code_version"], "test-code")
        self.assertEqual(
            manifest["coverage"],
            {
                "start_inclusive": "2024-01-01T00:00:00.000Z",
                "end_exclusive": "2024-04-01T00:00:00.000Z",
            },
        )
        self.assertEqual(manifest["raw_record_count"], 2)
        self.assertEqual([p["http_status"] for p in manifest["partitions"]], [200, 200, 204])
        self.assertEqual([p["feature_count"] for p in manifest["partitions"]], [2, 0, 0])
        for leaf, raw in zip(
            manifest["partitions"],
            (SYNTHETIC_FEATURE_COLLECTION, SYNTHETIC_EMPTY_FEATURE_COLLECTION, b""),
            strict=True,
        ):
            self.assertEqual((self.root / leaf["path"]).read_bytes(), raw)
            self.assertEqual(leaf["bytes"], len(raw))
            self.assertEqual(leaf["sha256"], hashlib.sha256(raw).hexdigest())
        key = f"control/committed/{batch}.json"
        self.assertEqual(json.loads(self.store.read(key)), manifest)
        self.assertEqual(self.runs.verify(batch), manifest)
        with patch.object(USGSClient, "query", side_effect=AssertionError("unexpected re-query")):
            self.assertEqual(self.runs.extract(batch, Partitioner(USGSClient(Session([]))), hist), manifest)

    def _interrupted_split(self) -> tuple[str, list[int], Any]:
        events = [ms(2024, 1, 3), ms(2024, 1, 20)]

        class Source(SyntheticCatalogSession):
            def get(self, url: str, *, params: dict[str, str], **kwargs: Any) -> requests.Response:
                if url.endswith("/query") and params["starttime"].startswith("2024-01-16"):
                    return response(400)
                return super().get(url, params=params, **kwargs)

        batch = self.runs.start("backfill", self.january, hist, code_version="test-code")
        with self.assertRaises(UnexpectedStatusError):
            self.runs.extract(batch, Partitioner(USGSClient(Source(events)), split_threshold=1), hist)
        self.assertEqual(self.store.list("control/committed/"), [])
        progress = json.loads(self.store.read(f"control/runs/{batch}/progress.json"))
        [leaf] = progress["partitions"]
        return batch, events, leaf

    def test_resume_reuses_verified_split_leaf_even_if_new_count_would_not_split(self) -> None:
        batch, events, leaf = self._interrupted_split()
        source = SyntheticCatalogSession(events)
        resumed = ManifestStore(LocalStorage(self.root))
        manifest = resumed.extract(batch, Partitioner(USGSClient(source)), hist)
        self.assertEqual(manifest["batch_id"], batch)
        self.assertEqual(manifest["partitions"][0], leaf)
        self.assertEqual(manifest["raw_record_count"], 2)
        self.assertEqual([p["starttime"] for p in source.count_calls], ["2024-01-16T12:00:00.000"])
        self.assertEqual([p["starttime"] for p in source.query_calls], ["2024-01-16T12:00:00.000"])

    def test_corrupt_or_missing_saved_leaf_blocks_resume_before_http(self) -> None:
        batch, _, leaf = self._interrupted_split()
        path = self.root / leaf["path"]
        original = path.read_bytes()
        source = SyntheticCatalogSession([])
        partitioner = Partitioner(USGSClient(source))
        for corrupt in (bytes([original[0] ^ 1]) + original[1:], None):
            if corrupt is None:
                path.unlink()
            else:
                path.write_bytes(corrupt)
            with self.subTest(corrupt=corrupt is not None), self.assertRaises(ManifestError):
                self.runs.extract(batch, partitioner, hist)
        self.assertEqual(source.count_calls, [])
        self.assertEqual(self.store.list("control/committed/"), [])

    def test_resume_rejects_changed_filters(self) -> None:
        batch, _, _ = self._interrupted_split()
        source = SyntheticCatalogSession([])
        with self.assertRaises(ManifestError):
            self.runs.extract(
                batch,
                Partitioner(USGSClient(source)),
                lambda start, end: replace(hist(start, end), min_magnitude=3.0),
            )
        self.assertEqual(source.count_calls, [])

    def test_resume_after_manifest_write_failure_does_not_refetch_saved_leaves(self) -> None:
        batch = self.runs.start("backfill", self.january, hist, code_version="test-code")
        source = SyntheticCatalogSession([])
        partitioner = Partitioner(USGSClient(source))
        put_once = self.store.put_once

        def fail_commit(key: str, data: bytes) -> None:
            if key.startswith("control/committed/"):
                raise StorageError("simulated interruption before publication")
            put_once(key, data)

        with patch.object(self.store, "put_once", side_effect=fail_commit), self.assertRaises(StorageError):
            self.runs.extract(batch, partitioner, hist)
        self.assertEqual(self.store.list("control/committed/"), [])
        manifest = self.runs.extract(batch, partitioner, hist)
        self.assertEqual(len(source.query_calls), 1)
        self.assertEqual(manifest["raw_record_count"], 0)

    def test_abrupt_process_exit_after_raw_write_leaves_no_commit_and_retry_succeeds(self) -> None:
        batch = self.runs.start("backfill", self.january, hist, code_version="test-code")
        child = """
import os
import sys
from pathlib import Path
from ingestion.clients.usgs import USGSClient
from ingestion.manifests import ManifestStore
from ingestion.partitioning import Partitioner
from ingestion.storage.local import LocalStorage
from tests.ingestion.test_partitioning import SyntheticCatalogSession, hist

class InterruptedStorage(LocalStorage):
    def put_once(self, key, data):
        super().put_once(key, data)
        if key.startswith("landing/"):
            os._exit(37)

store = InterruptedStorage(Path(sys.argv[1]))
ManifestStore(store).extract(sys.argv[2], Partitioner(USGSClient(SyntheticCatalogSession([]))), hist)
"""
        result = subprocess.run(  # noqa: S603 - fixed argv: this interpreter + inline test script
            [sys.executable, "-B", "-c", child, str(self.root), batch],
            capture_output=True,
            text=True,
            timeout=30,
        )
        self.assertEqual(result.returncode, 37, result.stderr)
        [saved_key] = self.store.list("landing/")
        progress = json.loads(self.store.read(f"control/runs/{batch}/progress.json"))
        self.assertEqual(progress["partitions"], [])
        self.assertEqual(progress["pending_partition"]["path"], saved_key)
        self.assertEqual(self.store.list("control/committed/"), [])
        source = SyntheticCatalogSession([])
        manifest = ManifestStore(LocalStorage(self.root)).extract(batch, Partitioner(USGSClient(source)), hist)
        self.assertEqual(source.count_calls, [])
        self.assertEqual(source.query_calls, [])
        self.assertEqual(manifest["partitions"][0]["path"], saved_key)
        self.assertEqual(self.store.list("landing/"), [saved_key])

    def test_pending_leaf_without_raw_is_fetched_after_resume(self) -> None:
        batch = self.runs.start("backfill", self.january, hist, code_version="test-code")
        source = SyntheticCatalogSession([])
        partitioner = Partitioner(USGSClient(source))
        with (
            patch.object(self.store, "put_once", side_effect=StorageError("raw publish interrupted")),
            self.assertRaises(StorageError),
        ):
            self.runs.extract(batch, partitioner, hist)
        self.assertEqual(self.store.list("landing/"), [])
        self.assertEqual(self.store.list("control/committed/"), [])
        manifest = self.runs.extract(batch, partitioner, hist)
        self.assertEqual(len(source.query_calls), 2)
        self.assertEqual(len(manifest["partitions"]), 1)

    def test_verify_rejects_tampered_schema_coverage_and_totals(self) -> None:
        batch = self.runs.start("backfill", self.january, hist, code_version="test-code")
        self.runs.extract(batch, Partitioner(USGSClient(SyntheticCatalogSession([]))), hist)
        path = self.root / f"control/committed/{batch}.json"
        original = json.loads(path.read_bytes())
        changes: tuple[dict[str, object], ...] = (
            {"schema_version": "2.0.0"},
            {"raw_record_count": True},
            {"raw_record_count": 1},
            {"partitions": []},
            {"coverage": {"start_inclusive": "2024-01-01T00:00:00.000Z", "end_exclusive": "2024-03-01T00:00:00.000Z"}},
        )
        for changed in changes:
            with self.subTest(changed=changed), self.assertRaises(ManifestError):
                path.write_text(json.dumps({**original, **changed}), encoding="utf-8")
                self.runs.verify(batch)
        path.write_text(json.dumps(original), encoding="utf-8")
        (self.root / original["partitions"][0]["path"]).write_bytes(b"tampered")
        with self.assertRaises(ManifestError):
            self.runs.verify(batch)

    def test_filter_factory_cannot_change_scope_in_a_later_partition(self) -> None:
        requested = TimeWindow(self.january.start_ms, ms(2024, 3, 1))

        def filters(start: datetime, end: datetime) -> QueryFilters:
            return replace(hist(start, end), min_magnitude=6.0 if start.month == 2 else 2.5)

        source = SyntheticCatalogSession([])
        batch = self.runs.start("backfill", requested, filters, code_version="test-code")
        with self.assertRaises(ManifestError):
            self.runs.extract(batch, Partitioner(USGSClient(source, config=IngestionConfig())), filters)
        self.assertEqual(len(source.query_calls), 1)
        self.assertEqual(self.store.list("control/committed/"), [])

    def test_verify_rejects_incomplete_query_provenance(self) -> None:
        batch = self.runs.start("backfill", self.january, hist, code_version="test-code")
        manifest = self.runs.extract(batch, Partitioner(USGSClient(SyntheticCatalogSession([]))), hist)
        path = self.root / f"control/committed/{batch}.json"
        leaf = manifest["partitions"][0]
        for field in ("limit", "orderby", "nodata"):
            with self.subTest(field=field), self.assertRaises(ManifestError):
                query = {key: value for key, value in leaf["query_params"].items() if key != field}
                path.write_text(
                    json.dumps({**manifest, "partitions": [{**leaf, "query_params": query}]}), encoding="utf-8"
                )
                self.runs.verify(batch)
        path.write_text(json.dumps({**manifest, "partitions": [{**leaf, "count_preflight": None}]}), encoding="utf-8")
        with self.assertRaises(ManifestError):
            self.runs.verify(batch)
