"""T17 against immutable local snapshots from a synthetic USGS source."""

import json
import unittest
from collections import Counter
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any
from unittest.mock import Mock

from requests import Response

from ingestion.backfill import extract_backfill, start_backfill
from ingestion.clients.usgs import USGSClient, sha256_hex
from ingestion.config import IngestionConfig
from ingestion.manifests import CommittedManifest, ManifestStore
from ingestion.partitioning import Partitioner, TimeWindow
from ingestion.reconcile import CatalogReconciler
from ingestion.storage.local import LocalStorage
from seismoscope_bronze.delta import SparkSession, load_delta_batch
from seismoscope_bronze.loader import apply_snapshot
from seismoscope_bronze.source import Audit, BronzeError, Observation, Snapshot, read_snapshot
from tests.ingestion.test_incremental import RevisionCatalog
from tests.ingestion.test_partitioning import SyntheticCatalogSession, hist, ms, response
from tests.ingestion.test_reconcile import BASELINE, START, WEEK, DetailCatalog, detail, feature

OBSERVED = datetime(2024, 4, 1, 1, 2, 3, 456000, tzinfo=UTC)
UPDATED_MS = ms(2024, 1, 2) + 123
FEATURE = f'{{ "type":"Feature","id":"synthetic","properties":{{"updated": {UPDATED_MS},"place":"Café \\u00e9"}} }}'
MALFORMED_FIELDS = '{"type":"Feature","properties":{"updated":true}}'


class SyntheticSource(SyntheticCatalogSession):
    def __init__(self, features: list[str]) -> None:
        super().__init__([])
        self.features = features

    def get(self, url: str, *, params: dict[str, str], **kwargs: Any) -> Response:
        month = params["starttime"][5:7]
        if url.endswith("/count"):
            return response(200, json.dumps({"count": len(self.features) if month == "01" else 0}).encode())
        if month == "03":
            return response(204)
        features = ",\n ".join(self.features) if month == "01" else ""
        body = (
            '{"metadata": {"features":[{"id":"decoy"}]}, '
            f'"features": [\n{features}\n], "type":"FeatureCollection"}}'
        )
        return response(200, body.encode())


class LocalTarget:
    """Local stand-in for table contents, including failed or interrupted writes."""

    def __init__(self) -> None:
        self.rows: list[Observation] = []
        self.audits: dict[str, Audit] = {}
        self.writes: list[str] = []
        self.fail_audit = False

    def audit_exists(self, snapshot: Snapshot) -> bool:
        existing = self.audits.get(snapshot.audit.batch_id)
        if existing is not None and existing != snapshot.audit:
            raise BronzeError("conflicting audit")
        return existing is not None

    def observations_missing(self, snapshot: Snapshot) -> bool:
        expected = Counter(snapshot.observations)
        current = Counter(row for row in self.rows if row.run_id == snapshot.audit.batch_id)
        if current - expected:
            raise BronzeError("conflicting observations")
        return bool(expected - current)

    def insert_observations(self, snapshot: Snapshot) -> None:
        self.writes.append("observations")
        self.rows.extend(row for row in snapshot.observations if row not in self.rows)

    def insert_audit(self, snapshot: Snapshot) -> None:
        self.writes.append("audit")
        if self.fail_audit:
            raise BronzeError("simulated interruption")
        self.audits.setdefault(snapshot.audit.batch_id, snapshot.audit)


class BronzeTests(unittest.TestCase):
    def setUp(self) -> None:
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.storage = LocalStorage(self.root)
        self.store = ManifestStore(self.storage, clock=lambda: OBSERVED)
        self.target = LocalTarget()
        self.window = TimeWindow(ms(2024, 1, 1), ms(2024, 4, 1))

    def commit(self, features: list[str]) -> CommittedManifest:
        batch = self.store.start("backfill", self.window, hist, code_version="synthetic-fixture")
        client = USGSClient(SyntheticSource(features), utcnow=lambda: OBSERVED)
        return self.store.extract(batch, Partitioner(client), hist)

    def load(self, key: str) -> Snapshot:
        snapshot = read_snapshot(self.storage, key)
        apply_snapshot(self.target, snapshot)
        return snapshot

    def test_exact_bytes_empty_partitions_and_replay(self) -> None:
        manifest = self.commit([FEATURE, MALFORMED_FIELDS])
        key = f"control/committed/{manifest['batch_id']}.json"
        snapshot = self.load(key)
        first, second = snapshot.observations
        self.assertEqual(first.raw_feature, FEATURE)
        self.assertEqual(first.payload_sha256, sha256_hex(FEATURE.encode()))
        self.assertEqual(first.source_event_id, "synthetic")
        self.assertEqual(first.source_updated_at, datetime(2024, 1, 2, 0, 0, 0, 123000, tzinfo=UTC))
        self.assertEqual(first.observed_at, OBSERVED)
        self.assertEqual(first.source_file, manifest["partitions"][0]["path"])
        self.assertEqual(first.file_sha256, manifest["partitions"][0]["sha256"])
        self.assertEqual(second.raw_feature, MALFORMED_FIELDS)
        self.assertIsNone(second.source_event_id)
        self.assertIsNone(second.source_updated_at)
        self.assertEqual([first.row_index, second.row_index], [0, 1])
        self.assertNotEqual(first.observation_id, second.observation_id)
        self.assertEqual(snapshot.audit.manifest_sha256, sha256_hex(self.storage.read(key)))
        self.assertEqual(snapshot.audit.expected_count, snapshot.audit.observed_count)
        self.assertEqual(snapshot.audit.observed_count, 2)
        self.assertEqual(snapshot.audit.file_count, 3)
        files = json.loads(snapshot.audit.files_json)
        self.assertEqual([item["http_status"] for item in files], [200, 200, 204])
        self.assertEqual([item["feature_count"] for item in files], [2, 0, 0])
        self.assertEqual(self.load(key), snapshot)
        self.assertEqual(self.target.rows, list(snapshot.observations))
        self.assertEqual(self.target.writes, ["observations", "audit"])
        self.assertEqual(len(self.target.audits), 1)

    def test_empty_batch_is_audited(self) -> None:
        manifest = self.commit([])
        snapshot = self.load(f"control/committed/{manifest['batch_id']}.json")
        self.assertEqual(snapshot.observations, ())
        self.assertEqual(snapshot.audit.observed_count, 0)
        self.assertEqual(snapshot.audit.file_count, 3)
        self.assertEqual(self.target.writes, ["audit"])

    def test_invalid_utf8_projection_and_out_of_range_update_remain_in_raw(self) -> None:
        raw = r'{"type":"Feature","id":"\ud800","properties":{"updated":99999999999999999999999}}'
        manifest = self.commit([raw])
        [observation] = self.load(f"control/committed/{manifest['batch_id']}.json").observations
        self.assertIsNone(observation.source_event_id)
        self.assertIsNone(observation.source_updated_at)
        self.assertEqual(observation.raw_feature, raw)
        self.assertEqual(observation.payload_sha256, sha256_hex(raw.encode()))

    def test_revisions_and_repeated_rows_remain_observations(self) -> None:
        first = self.commit([FEATURE, FEATURE])
        second = self.commit([FEATURE.replace(str(UPDATED_MS), str(UPDATED_MS + 1))])
        for manifest in (first, second):
            self.load(f"control/committed/{manifest['batch_id']}.json")
        self.assertEqual({row.source_event_id for row in self.target.rows}, {"synthetic"})
        self.assertEqual(len({row.observation_id for row in self.target.rows}), 3)
        self.assertEqual(len({row.payload_sha256 for row in self.target.rows}), 2)
        self.assertEqual(len(self.target.audits), 2)

    def test_uncommitted_missing_and_corrupt_inputs_have_no_sink_effect(self) -> None:
        uncommitted = self.store.start("backfill", self.window, hist, code_version="synthetic-fixture")
        manifest = self.commit([FEATURE])
        key = f"control/committed/{manifest['batch_id']}.json"
        for uri in (
            f"control/runs/{uncommitted}/progress.json",
            f"control/committed/{uncommitted}.json",
            f"../{key}",
            manifest["partitions"][0]["path"],
        ):
            with self.subTest(uri=uri), self.assertRaises(BronzeError):
                self.load(uri)
        path = self.root / manifest["partitions"][-1]["path"]
        path.write_bytes(b"unexpected payload for a 204")
        with self.assertRaises(BronzeError):
            self.load(key)
        path.unlink()
        with self.assertRaises(BronzeError):
            self.load(key)
        self.assertEqual(self.target.writes, [])

    def test_delta_entry_point_verifies_before_sql_and_rejects_unsafe_catalog(self) -> None:
        spark = Mock(spec=SparkSession)
        manifest = self.commit([FEATURE])
        key = f"control/committed/{manifest['batch_id']}.json"
        with self.assertRaisesRegex(BronzeError, "invalid Bronze catalog name"):
            load_delta_batch(spark, self.root, key, catalog="workspace`.`foreign")
        (self.root / manifest["partitions"][0]["path"]).unlink()
        with self.assertRaises(BronzeError):
            load_delta_batch(spark, self.root, key, catalog="workspace")
        self.assertEqual(spark.mock_calls, [])

    def test_mismatched_manifest_count_rejected(self) -> None:
        manifest = self.commit([FEATURE])
        key = f"control/committed/{manifest['batch_id']}.json"
        manifest["raw_record_count"] = 0
        (self.root / key).write_text(json.dumps(manifest), encoding="utf-8")
        with self.assertRaises(BronzeError):
            self.load(key)
        self.assertEqual(self.target.writes, [])

    def test_duplicate_top_level_features_array_is_rejected(self) -> None:
        manifest = self.commit([f'{FEATURE}], "features": [{FEATURE}'])
        with self.assertRaisesRegex(BronzeError, "ambiguous top-level features array"):
            self.load(f"control/committed/{manifest['batch_id']}.json")
        self.assertEqual(self.target.writes, [])

    def test_interrupted_audit_recovers_and_missing_audited_observations_fail(self) -> None:
        manifest = self.commit([FEATURE])
        key = f"control/committed/{manifest['batch_id']}.json"
        self.target.fail_audit = True
        with self.assertRaises(BronzeError):
            self.load(key)
        self.assertEqual(len(self.target.rows), 1)
        self.assertEqual(self.target.audits, {})
        self.target.fail_audit = False
        self.load(key)
        self.assertEqual(self.target.writes, ["observations", "audit", "audit"])
        self.target.rows.clear()
        with self.assertRaises(BronzeError):
            self.load(key)
        self.assertEqual(len(self.target.writes), 3)

    def test_altered_manifest_and_duplicate_target_rows_fail(self) -> None:
        manifest = self.commit([FEATURE])
        key = f"control/committed/{manifest['batch_id']}.json"
        self.load(key)
        raw = self.storage.read(key)
        (self.root / key).write_bytes(raw + b"\n")
        with self.assertRaises(BronzeError):
            self.load(key)
        (self.root / key).write_bytes(raw)
        self.target.rows.extend(self.target.rows[:])
        with self.assertRaises(BronzeError):
            self.load(key)
        self.assertEqual(self.target.writes, ["observations", "audit"])

    def test_reconciliation_detail_and_scan_keep_separate_grains(self) -> None:
        config = IngestionConfig(historical_start=START)
        runs = ManifestStore(self.storage, clock=lambda: BASELINE)
        anchor = start_backfill(
            runs, config, started_at=BASELINE, start=None, end=None, code_version="synthetic-fixture"
        )
        extract_backfill(
            runs,
            USGSClient(RevisionCatalog([feature("found"), feature("moved"), feature("missing")]), config=config),
            config,
            anchor,
            deadline=float("inf"),
        )
        exact = detail(feature("moved", lon=-113.9))
        recent = DetailCatalog(
            [feature("found")],
            {("moved", False): (200, exact), ("missing", False): (404, b"synthetic response")},
        )
        client = USGSClient(recent, config=config, utcnow=lambda: WEEK, sleep=lambda _: None)
        report = CatalogReconciler(self.storage, client, config, clock=lambda: WEEK).run(
            baseline_batch_id=anchor, code_version="synthetic-fixture"
        )
        key = f"control/reconciliation/committed/{anchor}/{report['run_id']}.json"
        snapshot = self.load(key)
        [row] = snapshot.observations
        self.assertEqual(row.source_event_id, "moved")
        self.assertEqual(row.raw_feature.encode(), exact.strip())
        self.assertEqual(snapshot.audit.batch_id, report["run_id"])
        self.assertEqual(snapshot.audit.observed_count, 1)
        files = json.loads(snapshot.audit.files_json)
        self.assertIn(404, [item["http_status"] for item in files])
        scan_id = report["scans"]["recent"]["batch_id"]
        scan_key = f"control/committed/{scan_id}.json"
        self.load(scan_key)
        self.assertEqual({row.source_event_id for row in self.target.rows}, {"found", "moved"})
        self.assertEqual(self.load(key), snapshot)
        raw_report = self.storage.read(key)
        report["discrepancies"] = [item for item in report["discrepancies"] if item["event_id"] != "missing"]
        (self.root / key).write_text(json.dumps(report), encoding="utf-8")
        with self.assertRaisesRegex(BronzeError, "unresolved count"):
            read_snapshot(self.storage, key)
        report["unresolved_count"] = 0
        (self.root / key).write_text(json.dumps(report), encoding="utf-8")
        with self.assertRaisesRegex(BronzeError, "scan missing count"):
            read_snapshot(self.storage, key)
        (self.root / key).write_bytes(raw_report)
        (self.root / scan_key).unlink()
        with self.assertRaises(BronzeError):
            self.load(key)
