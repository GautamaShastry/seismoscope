"""Dispatch integration tests with a local filesystem and synthetic source data."""

from __future__ import annotations

import io
import json
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any
from unittest.mock import patch

from ingestion.backfill import extract_backfill, start_backfill
from ingestion.cli import main
from ingestion.clients.usgs import USGSClient
from ingestion.config import IngestionConfig
from ingestion.dispatch import (
    DispatchCoordinator,
    DispatchError,
    DispatchRejectedError,
    DispatchUnknownError,
    JobSnapshot,
    LocalDispatcher,
    dispatch_token,
)
from ingestion.incremental import CHECKPOINT_KEY, IncrementalCoordinator, IncrementalError
from ingestion.manifests import ManifestError, ManifestStore
from ingestion.storage.base import StorageError
from ingestion.storage.local import LocalStorage
from tests.ingestion.test_incremental import CATALOG_START, NEXT, T0, C, RevisionCatalog


class ScriptedDispatcher:
    def __init__(
        self,
        *,
        submissions: list[JobSnapshot | DispatchError] | None = None,
        polls: list[JobSnapshot | DispatchError] | None = None,
        repairs: list[JobSnapshot | DispatchError] | None = None,
    ) -> None:
        self.submissions = submissions or []
        self.polls = polls or []
        self.repairs = repairs or []
        self.submit_calls: list[tuple[str, str, str]] = []
        self.poll_calls: list[str] = []
        self.repair_calls: list[tuple[str, str]] = []

    @staticmethod
    def _next(results: list[JobSnapshot | DispatchError]) -> JobSnapshot:
        result = results.pop(0)
        if isinstance(result, DispatchError):
            raise result
        return result

    def submit(self, batch_id: str, manifest_uri: str, token: str) -> JobSnapshot:
        self.submit_calls.append((batch_id, manifest_uri, token))
        return self._next(self.submissions)

    def poll(self, job_run_id: str) -> JobSnapshot:
        self.poll_calls.append(job_run_id)
        return self._next(self.polls)

    def repair(self, job_run_id: str, token: str) -> JobSnapshot:
        self.repair_calls.append((job_run_id, token))
        return self._next(self.repairs)


class DispatchTests(unittest.TestCase):
    def setUp(self) -> None:
        root = TemporaryDirectory()
        self.addCleanup(root.cleanup)
        self.root = Path(root.name)
        self.store = LocalStorage(self.root)
        self.config = IngestionConfig(historical_start=CATALOG_START)
        runs = ManifestStore(self.store, clock=lambda: T0)
        anchor = start_backfill(runs, self.config, started_at=T0, start=None, end=None, code_version="fixture")
        extract_backfill(
            runs,
            USGSClient(RevisionCatalog([]), config=self.config),
            self.config,
            anchor,
            deadline=float("inf"),
        )
        self.batch = IncrementalCoordinator(
            self.store,
            USGSClient(RevisionCatalog([]), config=self.config),
            self.config,
            clock=lambda: C,
        ).run(code_version="fixture", backfill_batch_id=anchor)["batch_id"]

    def checkpoint(self) -> dict[str, Any]:
        state: dict[str, Any] = json.loads(self.store.read(CHECKPOINT_KEY))
        return state

    def test_local_dispatch_reopens_pending_checkpoint_and_retains_replay_after_new_batch(self) -> None:
        before = self.checkpoint()
        fresh_store = LocalStorage(self.root)
        state = DispatchCoordinator(fresh_store, LocalDispatcher(fresh_store)).run()
        self.assertEqual(state.batch_id, self.batch)
        self.assertEqual(state.dispatch_status, "succeeded")
        self.assertFalse(state.pending_dispatch)
        after = self.checkpoint()
        for field in ("occurrence_watermark", "revision_watermark", "manifest_uri", "last_batch_id"):
            self.assertEqual(before[field], after[field])
        self.assertEqual(after["job_run_id"], state.job_run_id)
        self.assertEqual(after["dispatch_token"], dispatch_token(self.batch))
        self.assertEqual(len(self.store.list("control/dispatch/mock/")), 1)

        never = ScriptedDispatcher()
        self.assertEqual(DispatchCoordinator(self.store, never).run(), state)
        self.assertEqual(self.checkpoint(), after)
        next_batch = IncrementalCoordinator(
            self.store,
            USGSClient(RevisionCatalog([]), config=self.config),
            self.config,
            clock=lambda: NEXT,
        ).run(code_version="next")
        current = self.checkpoint()
        self.assertNotEqual(next_batch["batch_id"], self.batch)
        self.assertEqual(DispatchCoordinator(self.store, never).run(batch_id=self.batch), state)
        self.assertEqual(self.checkpoint(), current)
        self.assertEqual(never.submit_calls, [])

    def test_ambiguous_submission_reuses_prepared_token_and_one_mock_job(self) -> None:
        store = self.store
        tokens: list[str] = []

        class LostResponse(LocalDispatcher):
            def submit(self, batch_id: str, manifest_uri: str, token: str) -> JobSnapshot:
                state = json.loads(store.read(CHECKPOINT_KEY))
                if state["dispatch_token"] != token or not state["pending_dispatch"]:
                    raise AssertionError("dispatch intent must be durable before submission")
                tokens.append(token)
                job = super().submit(batch_id, manifest_uri, token)
                if len(tokens) == 1:
                    raise DispatchUnknownError("synthetic response loss")
                return job

        dispatcher = LostResponse(store)
        unknown = DispatchCoordinator(store, dispatcher).run()
        self.assertEqual(unknown.dispatch_status, "submission_unknown")
        self.assertTrue(unknown.pending_dispatch)
        result = DispatchCoordinator(LocalStorage(self.root), dispatcher).run()
        self.assertFalse(result.pending_dispatch)
        self.assertEqual(tokens, [dispatch_token(self.batch)] * 2)
        self.assertEqual(len(store.list("control/dispatch/mock/")), 1)

    def test_completed_receipt_recovers_after_interrupted_checkpoint_ack(self) -> None:
        cas = self.store.compare_and_set

        def interrupt(key: str, version: str | None, document: dict[str, object]) -> str:
            if key == CHECKPOINT_KEY and document.get("pending_dispatch") is False:
                raise StorageError("synthetic interruption before checkpoint acknowledgment")
            return cas(key, version, document)

        with patch.object(self.store, "compare_and_set", side_effect=interrupt), self.assertRaises(StorageError):
            DispatchCoordinator(self.store, LocalDispatcher(self.store)).run()
        self.assertTrue(self.checkpoint()["pending_dispatch"])
        self.assertEqual(len(self.store.list("control/dispatch/completed/")), 1)
        never = ScriptedDispatcher()
        recovered = DispatchCoordinator(self.store, never).run()
        self.assertFalse(recovered.pending_dispatch)
        self.assertEqual(never.submit_calls, [])
        self.assertEqual(never.poll_calls, [])

    def test_confirmed_failure_blocks_new_ingestion_until_explicit_repair(self) -> None:
        driver = ScriptedDispatcher(
            submissions=[JobSnapshot("job-a", "queued")],
            polls=[DispatchUnknownError("lost status"), JobSnapshot("job-a", "failed")],
            repairs=[DispatchUnknownError("lost repair response"), JobSnapshot("job-a", "succeeded")],
        )
        dispatch = DispatchCoordinator(self.store, driver)
        self.assertEqual(dispatch.run().dispatch_status, "queued")
        self.assertEqual(dispatch.run().dispatch_status, "poll_unknown")
        failed = dispatch.run()
        self.assertEqual(failed.dispatch_status, "failed")
        self.assertTrue(failed.pending_dispatch)
        self.assertEqual(dispatch.run(), failed)
        self.assertEqual(driver.repair_calls, [])
        source = RevisionCatalog([])
        replay = IncrementalCoordinator(
            self.store,
            USGSClient(source, config=self.config),
            self.config,
            clock=lambda: NEXT,
        ).run(code_version="later")
        self.assertEqual(replay["batch_id"], self.batch)
        self.assertEqual(source.query_calls, [])

        repair = dispatch.run(repair=True)
        self.assertEqual(repair.dispatch_status, "repair_unknown")
        self.assertEqual(repair.repair_attempts, 1)
        self.assertNotEqual(repair.repair_token, repair.dispatch_token)
        done = dispatch.run()
        self.assertEqual(done.job_run_id, "job-a")
        self.assertEqual(done.repair_attempts, 1)
        self.assertEqual(done.dispatch_status, "succeeded")
        self.assertEqual(driver.repair_calls, [("job-a", done.repair_token)] * 2)
        self.assertEqual(len(driver.submit_calls), 1)

    def test_definite_submission_rejection_needs_explicit_retry_with_same_token(self) -> None:
        driver = ScriptedDispatcher(
            submissions=[DispatchRejectedError("not accepted"), JobSnapshot("job-a", "succeeded")],
        )
        dispatch = DispatchCoordinator(self.store, driver)
        rejected = dispatch.run()
        self.assertEqual(rejected.dispatch_status, "rejected")
        self.assertIsNone(rejected.job_run_id)
        self.assertTrue(rejected.pending_dispatch)
        self.assertEqual(dispatch.run(), rejected)
        done = dispatch.run(repair=True)
        self.assertEqual(done.repair_attempts, 1)
        self.assertEqual(done.dispatch_status, "succeeded")
        self.assertEqual([call[-1] for call in driver.submit_calls], [dispatch_token(self.batch)] * 2)
        self.assertEqual(driver.repair_calls, [])

    def test_corrupt_committed_payload_cannot_be_submitted(self) -> None:
        manifest = ManifestStore(self.store).verify(self.batch)
        (self.root / manifest["partitions"][0]["path"]).write_bytes(b"tampered")
        driver = ScriptedDispatcher()
        with self.assertRaises(ManifestError):
            DispatchCoordinator(self.store, driver).run()
        self.assertEqual(driver.submit_calls, [])
        self.assertEqual(self.checkpoint()["dispatch_token"], None)

    def test_competing_coordinator_cannot_submit(self) -> None:
        driver = ScriptedDispatcher()
        with self.store.coordinator_lock(), self.assertRaises(StorageError):
            DispatchCoordinator(LocalStorage(self.root), driver).run()
        self.assertEqual(driver.submit_calls, [])

    def test_next_extraction_rejects_checkpoint_with_active_job_marked_acknowledged(self) -> None:
        driver = ScriptedDispatcher(submissions=[JobSnapshot("job-a", "running")])
        DispatchCoordinator(self.store, driver).run()
        checkpoint = self.checkpoint()
        version = checkpoint.pop("version")
        checkpoint["pending_dispatch"] = False
        self.store.compare_and_set(CHECKPOINT_KEY, version, checkpoint)
        source = RevisionCatalog([])
        with self.assertRaises(IncrementalError):
            IncrementalCoordinator(
                self.store,
                USGSClient(source, config=self.config),
                self.config,
                clock=lambda: NEXT,
            ).run(code_version="next")
        self.assertEqual(source.query_calls, [])

    def test_next_extraction_requires_the_completed_dispatch_receipt(self) -> None:
        DispatchCoordinator(self.store, LocalDispatcher(self.store)).run()
        receipt = self.root / f"control/dispatch/completed/{self.batch}.json"
        receipt.unlink()
        source = RevisionCatalog([])
        with self.assertRaises(IncrementalError):
            IncrementalCoordinator(
                self.store,
                USGSClient(source, config=self.config),
                self.config,
                clock=lambda: NEXT,
            ).run(code_version="next")
        self.assertEqual(source.query_calls, [])

    def test_cli_dispatch_uses_local_adapter(self) -> None:
        out = io.StringIO()
        with redirect_stdout(out):
            result = main(["dispatch", "--batch-id", self.batch, "--output", str(self.root)])
        self.assertEqual(result, 0)
        state = json.loads(out.getvalue())
        self.assertEqual(state["batch_id"], self.batch)
        self.assertEqual(state["dispatch_status"], "succeeded")
        self.assertFalse(state["pending_dispatch"])
