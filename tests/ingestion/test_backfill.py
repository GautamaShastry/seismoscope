"""Historical CLI integration tests against a synthetic source and real local storage."""

from __future__ import annotations

import hashlib
import io
import json
import unittest
from collections.abc import Callable
from contextlib import redirect_stderr, redirect_stdout
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any
from unittest.mock import patch

from requests import Response

from ingestion.cli import _parse_args, main
from ingestion.clients.usgs import USGSClient
from ingestion.config import IngestionConfig
from ingestion.storage.local import LocalStorage
from tests.ingestion.synthetic_fixtures import SYNTHETIC_FEATURE_COLLECTION
from tests.ingestion.test_partitioning import SyntheticCatalogSession, ms, response

UTC = UTC
RUN_START = datetime(2025, 3, 1, 8, 2, 3, 456789, tzinfo=UTC)


class BackfillCliTests(unittest.TestCase):
    def setUp(self) -> None:
        root = TemporaryDirectory()
        self.addCleanup(root.cleanup)
        self.output = Path(root.name)

    def call_cli(
        self,
        args: list[str],
        source: SyntheticCatalogSession | None = None,
        *,
        utcnow: Callable[[], datetime] = lambda: RUN_START,
        monotonic: Callable[[], float] | None = None,
    ) -> tuple[int, str, str]:
        def make_client(**kwargs: Any) -> USGSClient:
            if source is None:
                self.fail("an offline command attempted to create a USGS client")
            return USGSClient(source, **kwargs)

        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err), patch("ingestion.cli.USGSClient", side_effect=make_client):
            try:
                code = main([*args, "--output", str(self.output)], utcnow=utcnow, monotonic=monotonic)
            except SystemExit as exc:
                code = int(exc.code or 0)
        return code, out.getvalue(), err.getvalue()

    def one_batch(self) -> str:
        [progress] = (self.output / "control" / "runs").glob("*/progress.json")
        return progress.parent.name

    def test_cli_defaults_to_a_separate_all_magnitude_root(self) -> None:
        args = _parse_args(["backfill", "--start", "2024-01-01", "--end", "2024-01-02"])
        self.assertEqual(args.output, Path("data/raw-all-magnitudes"))
        self.assertEqual(_parse_args(["verify", "--batch-id", "example"]).output, args.output)

    def test_backfill_records_frozen_bounds_filters_counts_and_exact_bytes(self) -> None:
        class Source(SyntheticCatalogSession):
            def get(self, url: str, *, params: dict[str, str], **kwargs: Any) -> Response:
                result = super().get(url, params=params, **kwargs)
                return result if url.endswith("/count") else response(200, SYNTHETIC_FEATURE_COLLECTION)

        midnight = ms(2024, 1, 1)
        source = Source([midnight + 123, midnight + 100_000])
        code, chatter, diagnostics = self.call_cli(
            ["backfill", "--start", "2024-01-01", "--end", "2024-01-02", "--code-version", "fixture"],
            source,
        )
        self.assertEqual(code, 0, diagnostics)
        summary = json.loads(chatter)
        batch = self.one_batch()
        self.assertIn(batch, diagnostics)
        self.assertEqual(summary["batch_id"], batch)
        self.assertEqual(summary["raw_record_count"], 2)
        manifest = json.loads((self.output / summary["manifest_path"]).read_bytes())
        self.assertEqual(manifest["started_at"], "2025-03-01T08:02:03.456Z")
        self.assertEqual(
            manifest["coverage"],
            {
                "start_inclusive": "2024-01-01T00:00:00.000Z",
                "end_exclusive": "2024-01-02T00:00:00.000Z",
            },
        )
        self.assertEqual(manifest["code_version"], "fixture")
        [leaf] = manifest["partitions"]
        self.assertEqual(leaf["count_preflight"], 2)
        self.assertEqual(leaf["sha256"], hashlib.sha256(SYNTHETIC_FEATURE_COLLECTION).hexdigest())
        self.assertEqual((self.output / leaf["path"]).read_bytes(), SYNTHETIC_FEATURE_COLLECTION)
        [query] = source.query_calls
        self.assertEqual(
            {
                k: query[k]
                for k in (
                    "minlatitude",
                    "maxlatitude",
                    "minlongitude",
                    "maxlongitude",
                    "eventtype",
                    "starttime",
                    "endtime",
                )
            },
            {
                "minlatitude": "32.0",
                "maxlatitude": "42.0",
                "minlongitude": "-125.0",
                "maxlongitude": "-114.0",
                "eventtype": "earthquake",
                "starttime": "2024-01-01T00:00:00.000",
                "endtime": "2024-01-01T23:59:59.999",
            },
        )
        self.assertNotIn("updatedafter", query)
        self.assertFalse((self.output / "control" / "checkpoint.json").exists())

    def test_full_history_freezes_t0_as_cutoff_before_first_request(self) -> None:
        source = SyntheticCatalogSession([], fail_query=400)
        code, _, diagnostics = self.call_cli(["backfill", "--full-history"], source)
        self.assertEqual(code, 1)
        batch = self.one_batch()
        self.assertIn(batch, diagnostics)
        progress = json.loads((self.output / f"control/runs/{batch}/progress.json").read_bytes())
        self.assertEqual(
            progress["coverage"],
            {
                "start_inclusive": "2000-01-01T00:00:00.000Z",
                "end_exclusive": "2025-03-01T08:02:03.456Z",
            },
        )
        self.assertEqual(progress["started_at"], progress["coverage"]["end_exclusive"])
        self.assertRegex(progress["code_version"], r"^sha256:[0-9a-f]{64}$")
        self.assertEqual(len(source.query_calls), 1)
        self.assertFalse((self.output / f"control/committed/{batch}.json").exists())

    def test_interrupted_run_resumes_same_frozen_range_and_offline_verify_detects_corruption(self) -> None:
        class Interrupted(SyntheticCatalogSession):
            def get(self, url: str, *, params: dict[str, str], **kwargs: Any) -> Response:
                if url.endswith("/query") and params["starttime"].startswith("2024-02"):
                    return response(400, b"source body is private")
                return super().get(url, params=params, **kwargs)

        code, _, diagnostics = self.call_cli(
            ["backfill", "--start", "2024-01-01", "--end", "2024-03-01"],
            Interrupted([ms(2024, 1, 3)]),
        )
        self.assertEqual(code, 1)
        batch = self.one_batch()
        self.assertIn(batch, diagnostics)
        self.assertNotIn("source body is private", diagnostics)
        committed = self.output / f"control/committed/{batch}.json"
        self.assertFalse(committed.exists())
        code, _, _ = self.call_cli(["verify", "--batch-id", batch])
        self.assertEqual(code, 1)

        source = SyntheticCatalogSession([ms(2024, 1, 3), ms(2024, 2, 5)])
        code, chatter, diagnostics = self.call_cli(
            ["resume", "--batch-id", batch],
            source,
            utcnow=lambda: datetime(2025, 3, 3, tzinfo=UTC),
        )
        self.assertEqual(code, 0, diagnostics)
        self.assertEqual(json.loads(chatter)["batch_id"], batch)
        self.assertEqual(json.loads(chatter)["raw_record_count"], 2)
        self.assertEqual([q["starttime"] for q in source.query_calls], ["2024-02-01T00:00:00.000"])
        manifest = json.loads(committed.read_bytes())
        self.assertEqual(manifest["started_at"], "2025-03-01T08:02:03.456Z")
        self.assertEqual(manifest["coverage"]["end_exclusive"], "2024-03-01T00:00:00.000Z")
        code, chatter, diagnostics = self.call_cli(["verify", "--batch-id", batch])
        self.assertEqual(code, 0, diagnostics)
        self.assertEqual(json.loads(chatter)["batch_id"], batch)
        (self.output / manifest["partitions"][0]["path"]).write_bytes(b"corrupted")
        code, _, diagnostics = self.call_cli(["verify", "--batch-id", batch])
        self.assertEqual(code, 1)
        self.assertIn("SHA-256", diagnostics)

    def test_invalid_range_or_timeout_fails_before_contacting_source(self) -> None:
        cases = [
            [],
            ["--start", "1999-12-31", "--end", "2000-01-02"],
            ["--start", "2024-01-01", "--end", "2024-01-01"],
            ["--start", "2024-01-02", "--end", "2024-01-01"],
            ["--start", "2024-01-01", "--end", "2026-01-01"],
            ["--start", "2024-01-01T01:00:00", "--end", "2024-01-02"],
            ["--start", "2024-01-01T01:00:00-05:00", "--end", "2024-01-02"],
            ["--start", "2024-01-01T01:00:00.0001Z", "--end", "2024-01-02"],
            ["--start", "2024-01-01", "--end", "2024-01-02", "--timeout-seconds", "nan"],
            ["--full-history", "--start", "2024-01-01", "--end", "2024-01-02"],
        ]
        for case in cases:
            with self.subTest(case=case):
                code, out, _ = self.call_cli(["backfill", *case])
                self.assertNotEqual(code, 0)
                self.assertEqual(out, "")
        self.assertFalse((self.output / "control").exists())

    def test_late_http_success_cannot_commit_and_batch_is_resumable(self) -> None:
        tick = [0.0]

        class SlowSource(SyntheticCatalogSession):
            def get(self, url: str, *, params: dict[str, str], **kwargs: Any) -> Response:
                result = super().get(url, params=params, **kwargs)
                if url.endswith("/query"):
                    tick[0] = 2.0
                return result

        code, _, diagnostics = self.call_cli(
            ["backfill", "--start", "2024-01-01", "--end", "2024-01-02", "--timeout-seconds", "1"],
            SlowSource([]),
            monotonic=lambda: tick[0],
        )
        batch = self.one_batch()
        self.assertEqual(code, 1)
        self.assertIn("deadline", diagnostics.lower())
        self.assertIn(batch, diagnostics)
        self.assertFalse((self.output / f"control/committed/{batch}.json").exists())
        self.assertEqual(list(self.output.glob("landing/**/*.geojson")), [])
        code, chatter, diagnostics = self.call_cli(["resume", "--batch-id", batch], SyntheticCatalogSession([]))
        self.assertEqual(code, 0, diagnostics)
        self.assertEqual(json.loads(chatter)["batch_id"], batch)

    def test_expired_final_verification_leaves_saved_data_for_zero_request_resume(self) -> None:
        tick = [0.0]
        original_read = LocalStorage.read

        def delayed_verification(store: LocalStorage, key: str) -> bytes:
            raw = original_read(store, key)
            if key.startswith("landing/"):
                tick[0] = 2.0
            return raw

        with patch.object(LocalStorage, "read", delayed_verification):
            code, _, diagnostics = self.call_cli(
                ["backfill", "--start", "2024-01-01", "--end", "2024-01-02", "--timeout-seconds", "1"],
                SyntheticCatalogSession([]),
                monotonic=lambda: tick[0],
            )
        batch = self.one_batch()
        self.assertEqual(code, 1)
        self.assertIn("deadline", diagnostics.lower())
        self.assertFalse((self.output / f"control/committed/{batch}.json").exists())
        self.assertEqual(len(list(self.output.glob("landing/**/*.geojson"))), 1)
        source = SyntheticCatalogSession([])
        code, chatter, diagnostics = self.call_cli(["resume", "--batch-id", batch], source)
        self.assertEqual(code, 0, diagnostics)
        self.assertEqual(source.query_calls, [])
        self.assertEqual(source.count_calls, [])
        self.assertEqual(json.loads(chatter)["batch_id"], batch)

    def test_resume_of_committed_batch_cannot_report_success_after_deadline(self) -> None:
        code, _, diagnostics = self.call_cli(
            ["backfill", "--start", "2024-01-01", "--end", "2024-01-02"],
            SyntheticCatalogSession([]),
        )
        self.assertEqual(code, 0, diagnostics)
        batch = self.one_batch()
        tick = [0.0]
        original_read = LocalStorage.read

        def delayed_verification(store: LocalStorage, key: str) -> bytes:
            raw = original_read(store, key)
            if key.startswith("landing/"):
                tick[0] = 2.0
            return raw

        source = SyntheticCatalogSession([])
        with patch.object(LocalStorage, "read", delayed_verification):
            code, out, diagnostics = self.call_cli(
                ["resume", "--batch-id", batch, "--timeout-seconds", "1"],
                source,
                monotonic=lambda: tick[0],
            )
        self.assertEqual(code, 1)
        self.assertEqual(out, "")
        self.assertIn("deadline", diagnostics.lower())
        self.assertEqual(source.count_calls, [])
        self.assertEqual(source.query_calls, [])
        self.assertEqual(self.call_cli(["verify", "--batch-id", batch])[0], 0)

    def test_resume_refuses_a_committed_legacy_scope_before_reading_payload(self) -> None:
        legacy = IngestionConfig(historical_min_magnitude=2.5)
        with patch("ingestion.cli.IngestionConfig", return_value=legacy):
            code, _, diagnostics = self.call_cli(
                ["backfill", "--start", "2024-01-01", "--end", "2024-01-02"],
                SyntheticCatalogSession([]),
            )
        self.assertEqual(code, 0, diagnostics)
        batch = self.one_batch()
        source = SyntheticCatalogSession([])
        with patch.object(LocalStorage, "read", autospec=True, side_effect=LocalStorage.read) as reads:
            code, out, diagnostics = self.call_cli(["resume", "--batch-id", batch], source)
        self.assertEqual(code, 1)
        self.assertEqual(out, "")
        self.assertIn("run filters changed since start", diagnostics)
        self.assertEqual([call.args[1] for call in reads.call_args_list], [f"control/committed/{batch}.json"])
        self.assertEqual((source.count_calls, source.query_calls), ([], []))
        self.assertEqual(self.call_cli(["verify", "--batch-id", batch])[0], 0)
