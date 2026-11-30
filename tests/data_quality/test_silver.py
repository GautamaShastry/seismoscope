"""Synthetic Bronze inputs that exercise Silver's catalog decisions."""

import json
import unittest
from datetime import UTC, datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock

from ingestion.backfill import extract_backfill, start_backfill
from ingestion.clients.usgs import USGSClient, sha256_hex
from ingestion.config import IngestionConfig
from ingestion.manifests import ManifestStore
from ingestion.reconcile import CatalogReconciler
from ingestion.storage.local import LocalStorage
from seismoscope_bronze.delta import SparkSession
from seismoscope_bronze.source import Observation, read_snapshot
from seismoscope_silver.catalog import Decision, SilverError, project_silver
from seismoscope_silver.delta import load_silver
from seismoscope_silver.evidence import reconciliation_decisions
from tests.ingestion.test_incremental import RevisionCatalog
from tests.ingestion.test_reconcile import BASELINE, WEEK, DetailCatalog, detail, feature

START = datetime(2024, 1, 1, tzinfo=UTC)


def day(offset: int) -> datetime:
    return START + timedelta(days=offset)


def observation(
    name: str,
    source: str,
    updated: int,
    observed: int,
    *,
    mag: float | None = 3.0,
    longitude: float = -118.0,
    depth: float = 2.0,
    event_type: str = "earthquake",
    status: str = "reviewed",
    omit: str = "",
) -> Observation:
    payload: dict[str, object] = {
        "type": "Feature",
        "id": source,
        "geometry": {"type": "Point", "coordinates": [longitude, 36, depth]},
        "properties": {
            "time": int(START.timestamp() * 1_000),
            "updated": int(day(updated).timestamp() * 1_000),
            "mag": mag,
            "magType": "ml",
            "type": event_type,
            "status": status,
        },
    }
    payload.pop(omit, None)
    raw = json.dumps(payload, sort_keys=True)
    return Observation(
        "synthetic-run",
        "synthetic-partition",
        0,
        name,
        raw,
        sha256_hex(raw.encode()),
        source,
        day(updated),
        day(observed),
        "synthetic-source",
        sha256_hex(b"synthetic-source"),
    )


class SilverTests(unittest.TestCase):
    def test_revision_time_precedes_observation_time_and_repeats_keep_first_seen(self) -> None:
        old = observation("old", "nc1", 1, 4)
        new = observation("new", "nc1", 3, 3, mag=4.0)
        repeat = observation("repeat", "nc1", 3, 5, mag=4.0)
        first = project_silver([old, new, repeat])
        self.assertEqual(first, project_silver([repeat, old, new, repeat]))
        [current] = first.current
        self.assertEqual(current.event.magnitude, 4.0)
        self.assertEqual(current.first_observed_at, day(3))
        self.assertEqual(len(first.history), 2)
        self.assertEqual(first.accepted_count, 3)
        self.assertEqual(first.rejected, ())

    def test_conflicting_revision_is_quarantined_and_current_falls_back(self) -> None:
        prior = observation("prior", "nc1", 1, 2, mag=2.8)
        one = observation("first", "nc1", 3, 3, mag=3.2)
        two = observation("second", "nc1", 3, 5, mag=3.5)
        result = project_silver([two, prior, one])
        self.assertEqual(result.current[0].event.magnitude, 2.8)
        self.assertEqual({row.observation_id for row in result.rejected}, {"first", "second"})
        self.assertEqual({row.reason for row in result.rejected}, {"revision_conflict"})
        self.assertEqual(result.input_count, result.accepted_count + len(result.rejected))
        only_conflict = project_silver([one, two])
        self.assertEqual(only_conflict.history, ())
        self.assertFalse(only_conflict.current[0].event.is_active)
        self.assertIsNone(only_conflict.current[0].event.magnitude)

    def test_invalid_input_fields_and_non_earthquake_are_accounted_for(self) -> None:
        rows = [
            observation("id", "nc1", 1, 1, omit="id"),
            observation("time", "nc2", 1, 1, omit="properties"),
            observation("coords", "nc3", 1, 1, longitude=181),
            observation("explosion", "nc4", 1, 1, event_type="explosion"),
            observation("valid", "nc5", 1, 1, mag=None, depth=-0.5),
        ]
        result = project_silver(rows)
        self.assertEqual(
            {row.observation_id: row.reason for row in result.rejected},
            {
                "id": "invalid_id",
                "time": "invalid_time",
                "coords": "invalid_coordinates",
                "explosion": "non_earthquake",
            },
        )
        [current] = result.current
        self.assertIsNone(current.event.magnitude)
        self.assertTrue(current.event.negative_depth)
        self.assertTrue(current.event.is_active)

    def test_revisions_update_magnitude_scope_and_type(self) -> None:
        rows = [
            observation("old", "nc1", 1, 1),
            observation("lesser", "nc1", 2, 2, mag=1.5),
            observation("moved", "nc1", 3, 3, longitude=-113),
            observation("retyped", "nc1", 4, 4, event_type="explosion"),
        ]
        result = project_silver(rows)
        self.assertEqual(
            [version.event.state for version in result.history],
            ["active", "active", "outside_study_area", "excluded_type"],
        )
        self.assertEqual(result.history[1].event.magnitude, 1.5)
        self.assertFalse(result.current[0].event.is_active)
        self.assertEqual(result.accepted_count, 4)

    def test_confirmed_alias_retires_old_current_and_preserves_its_history(self) -> None:
        old = observation("old", "old-id", 1, 1)
        preferred = observation("preferred", "new-id", 2, 3, mag=4.0)
        late_old = observation("late-old", "old-id", 2, 4, mag=5.0)
        proof = Decision("alias", "old-id", "new-id", day(3), preferred.observation_id, "proof", "report")
        result = project_silver([preferred, old, late_old], [proof])
        current = {row.canonical_event_id: row for row in result.current}
        self.assertEqual(current["old-id"].event.state, "superseded_alias")
        self.assertEqual(current["old-id"].replacement_id, "new-id")
        self.assertTrue(current["new-id"].event.is_active)
        self.assertEqual(current["new-id"].event.magnitude, 4.0)
        self.assertEqual(result.rejected, ())
        self.assertEqual({row.canonical_event_id for row in result.history}, {"old-id", "new-id"})
        [alias] = result.aliases
        self.assertEqual((alias.source_id, alias.canonical_event_id, alias.valid_from), ("old-id", "new-id", day(3)))

    def test_alias_remapping_closes_prior_interval_and_cycle_is_quarantined(self) -> None:
        rows = [observation("b", "b", 1, 2), observation("c", "c", 3, 4), observation("a", "a", 4, 5)]
        evidence = [
            Decision("alias", "a", "b", day(2), "b", "proof-b", "report"),
            Decision("alias", "a", "c", day(4), "c", "proof-c", "report"),
            Decision("alias", "c", "a", day(5), "a", "proof-a", "report"),
        ]
        result = project_silver(rows, evidence)
        self.assertEqual(result, project_silver(reversed(rows), reversed(evidence)))
        self.assertEqual(
            [(row.canonical_event_id, row.valid_to) for row in result.aliases], [("b", day(4)), ("c", None)]
        )
        self.assertEqual([(row.observation_id, row.reason) for row in result.rejected], [("a", "alias_conflict")])

    def test_explicit_and_documented_deletions_are_inactive(self) -> None:
        rows = [
            observation("old", "by-detail", 1, 1),
            observation("deleted", "by-detail", 2, 2, status="deleted"),
            observation("known", "by-response", 1, 1),
            observation("late", "by-response", 2, 6),
        ]
        proof = Decision("deleted", "by-response", None, day(4), None, "response-digest", "report")
        result = project_silver(rows, [proof])
        self.assertEqual({row.event.state for row in result.current}, {"deleted"})
        evidence = next(row for row in result.current if row.canonical_event_id == "by-response")
        self.assertIsNone(evidence.source_updated_at)
        self.assertEqual(evidence.first_observed_at, day(4))
        self.assertEqual(evidence.event.occurred_at, START)
        self.assertEqual(result.accepted_count, 4)

    def test_duplicate_409_proofs_use_a_single_version_and_uncontested_prior(self) -> None:
        prior = observation("prior", "nc1", 1, 1, mag=2.5)
        tied_one = observation("first", "nc1", 2, 2, mag=3.5)
        tied_two = observation("second", "nc1", 2, 3, mag=4.5)
        proof = Decision("deleted", "nc1", None, day(4), None, "response-digest", "first-report")
        repeated = proof._replace(report_uri="second-report")
        result = project_silver([prior, tied_one, tied_two], [proof, repeated])
        self.assertEqual(len(result.history), 2)
        self.assertEqual(result.current[0].event.magnitude, 2.5)
        self.assertEqual(result.current[0].source_file, "first-report")
        self.assertEqual(len(result.rejected), 2)

    def test_deleting_linked_source_id_does_not_delete_preferred_id(self) -> None:
        old = observation("old", "old-id", 1, 1)
        preferred = observation("preferred", "new-id", 2, 3)
        deleted = observation("old-deleted", "old-id", 4, 4, status="deleted")
        link = Decision("alias", "old-id", "new-id", day(3), preferred.observation_id, "proof", "report")
        response = Decision("deleted", "old-id", None, day(5), None, "response-digest", "report")
        result = project_silver([old, preferred, deleted], [link, response])
        current = {row.canonical_event_id: row for row in result.current}
        self.assertTrue(current["new-id"].event.is_active)
        self.assertEqual(current["old-id"].event.state, "superseded_alias")

    def test_reconciliation_uses_verified_alias_and_409_even_with_invalid_supplemental_record(self) -> None:
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        storage = LocalStorage(Path(directory.name))
        config = IngestionConfig(historical_start=START)
        runs = ManifestStore(storage, clock=lambda: BASELINE)
        batch = start_backfill(
            runs, config, started_at=BASELINE, start=None, end=None, code_version="synthetic-fixture"
        )
        known = [feature(source) for source in ("old-id", "gone", "missing", "old-deleted")]
        baseline_client = USGSClient(RevisionCatalog(known), config=config, utcnow=lambda: BASELINE)
        extract_backfill(runs, baseline_client, config, batch, deadline=float("inf"))
        preferred = feature("new-id", aliases=",new-id,old-id,")
        deleted_preferred = feature("new-deleted", aliases=",new-deleted,old-deleted,", status="deleted")
        del deleted_preferred["geometry"]
        bad_tombstone = feature("gone", status="deleted")
        del bad_tombstone["geometry"]
        source = DetailCatalog(
            [preferred],
            {
                ("old-id", False): (200, detail(preferred)),
                ("gone", False): (409, b"synthetic documented response"),
                ("gone", True): (200, detail(bad_tombstone)),
                ("old-deleted", False): (200, detail(deleted_preferred)),
            },
        )
        client = USGSClient(source, config=config, utcnow=lambda: WEEK, sleep=lambda _: None)
        report = CatalogReconciler(storage, client, config, clock=lambda: WEEK).run(
            baseline_batch_id=batch, code_version="synthetic-fixture"
        )
        uri = f"control/reconciliation/committed/{report['anchor_batch_id']}/{report['run_id']}.json"
        snapshot = read_snapshot(storage, uri)
        decisions = reconciliation_decisions(storage, uri, snapshot.audit.manifest_sha256, snapshot.observations)
        self.assertEqual(
            {(item.action, item.source_id) for item in decisions},
            {("alias", "old-id"), ("deleted", "gone"), ("alias", "old-deleted"), ("deleted", "new-deleted")},
        )
        baseline = read_snapshot(storage, f"control/committed/{batch}.json")
        result = project_silver((*baseline.observations, *snapshot.observations), decisions)
        current = {row.canonical_event_id: row for row in result.current}
        self.assertEqual(current["gone"].event.state, "deleted")
        self.assertEqual(current["old-id"].replacement_id, "new-id")
        self.assertFalse(current["old-deleted"].event.is_active)
        self.assertEqual(current["old-deleted"].replacement_id, "new-deleted")
        self.assertEqual(current["new-deleted"].event.state, "deleted")
        self.assertTrue(current["missing"].event.is_active)
        self.assertEqual([row.reason for row in result.rejected], ["invalid_coordinates", "invalid_coordinates"])
        with self.assertRaisesRegex(SilverError, "differs from the Bronze"):
            reconciliation_decisions(storage, uri, snapshot.audit.manifest_sha256, ())

    def test_silver_runtime_stops_before_writes_when_audit_counts_disagree(self) -> None:
        spark = Mock(spec=SparkSession)
        spark.sql.return_value.collect.return_value = [("a", "uri", "digest", "backfill", 3, 2)]
        with self.assertRaisesRegex(SilverError, "audits do not reconcile"):
            load_silver(spark, Path("."), catalog="workspace")
        self.assertEqual(spark.sql.call_count, 1)
        spark.createDataFrame.assert_not_called()

    def test_silver_runtime_stages_unique_current_and_history_for_replay(self) -> None:
        spark = Mock(spec=SparkSession)
        prior = observation("prior", "nc1", 1, 3)
        newer = observation("newer", "nc1", 2, 2, mag=4.0)._replace(row_index=1)
        rows = [
            (*row[:7], int(day(revision).timestamp() * 1_000), int(row.observed_at.timestamp() * 1_000), *row[9:])
            for row, revision in ((prior, 1), (newer, 2))
        ]

        def sql(query: str, *, args: dict[str, str]) -> Mock:
            result = Mock()
            if query.startswith("SELECT batch_id"):
                result.collect.return_value = [(prior.run_id, "uri", "digest", "backfill", 2, 2)]
            elif query.startswith("SELECT r.run_id"):
                result.collect.return_value = rows
            else:
                result.collect.return_value = []
            return result

        spark.sql.side_effect = sql
        first = load_silver(spark, Path("."), catalog="workspace")
        self.assertEqual(first, load_silver(spark, Path("."), catalog="workspace"))
        self.assertEqual(tuple(first), (2, 2, 0, 1, 2, 0))
        staged = [call.args[0] for call in spark.createDataFrame.call_args_list]
        self.assertEqual([len(table) for table in staged[:4]], [2, 0, 0, 1])
        self.assertEqual(staged[:4], staged[4:])
