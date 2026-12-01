"""Check private catalog preparation against synthetic committed backfills."""

from __future__ import annotations

import json
import unittest
from datetime import UTC, datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any
from unittest.mock import patch

from forecasting.prepare import prepare_catalog
from ingestion.backfill import extract_backfill, start_backfill
from ingestion.clients.usgs import USGSClient, sha256_hex
from ingestion.config import IngestionConfig
from ingestion.manifests import ManifestError, ManifestStore
from ingestion.storage.local import LocalStorage
from seismoscope_eda.windows import EdaError
from seismoscope_gold.geography import build_grid
from tests.ingestion.test_incremental import RevisionCatalog, event

_START = datetime(2019, 1, 1, tzinfo=UTC)
_END = _START + timedelta(days=23)
_HOLDOUT = datetime(2023, 1, 1, tzinfo=UTC)
_OCCURRED = _START + timedelta(days=6)
_TIME, _FIRST, _SECOND = (int((_OCCURRED + timedelta(days=offset)).timestamp() * 1000) for offset in range(3))


class PrepareCatalogTests(unittest.TestCase):
    def setUp(self) -> None:
        temporary = TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        work = Path(temporary.name)
        self.root = work / "snapshot"
        self.storage = LocalStorage(self.root)
        self.output = work / "output" / "catalog.json"
        self.store = ManifestStore(self.storage, clock=lambda: _HOLDOUT + timedelta(days=1))
        self.config = IngestionConfig()

    def _commit(self, rows: list[dict[str, Any]], start: datetime = _START, end: datetime = _END) -> str:
        batch = start_backfill(self.store, self.config, started_at=end, start=start, end=end, code_version="synthetic")
        client = USGSClient(RevisionCatalog(rows), config=self.config)
        extract_backfill(self.store, client, self.config, batch, deadline=float("inf"))
        return batch

    def test_applies_silver_revisions_before_filtering_and_keeps_zero_cells(self) -> None:
        first = self._commit(
            [
                event("dropped", _TIME, _FIRST, 5.0),
                event("raised", _TIME, _FIRST, 2.0),
                event("unknown", _TIME, _FIRST, None),
                event("tie", _TIME, _FIRST, 4.0),
            ]
        )
        second = self._commit(
            [
                event("dropped", _TIME, _SECOND, 2.9),
                event("raised", _TIME, _SECOND, 3.0),
                event("tie", _TIME, _FIRST, 4.1),
            ]
        )

        self.assertEqual(prepare_catalog(self.storage, [first, second], self.output), (3, 2))
        initial = self.output.read_bytes()
        catalog = json.loads(initial)
        self.assertEqual(catalog["schema_version"], "1.0.0")
        self.assertEqual(catalog["catalog_semantics"], "retrospective_available_revised_catalog")
        self.assertEqual(catalog["coverage"], [[_START.isoformat(), _END.isoformat()]])
        self.assertEqual(catalog["resolution"], 3)
        self.assertEqual(catalog["minimum_known_magnitude"], 3.0)
        self.assertEqual(catalog["active_events"], 3)
        self.assertEqual(catalog["rejected_observations"], 2)
        sources = catalog["manifest_inputs"]
        self.assertEqual([item["batch_id"] for item in sources], sorted((first, second)))
        for source in sources:
            self.assertEqual(source["sha256"], sha256_hex(self.storage.read(source["uri"])))

        grid = build_grid(3)
        cells = catalog["cells"]
        self.assertEqual(catalog["grid_version"], grid.version)
        self.assertEqual(
            {cell: values["area_km2"] for cell, values in cells.items()},
            {cell: value.clipped_area_km2 for cell, value in grid.cells.items()},
        )
        assigned = grid.assign(-119, 34)
        occurred = _OCCURRED.isoformat(timespec="milliseconds")
        self.assertEqual(cells[assigned]["events"], [[occurred, None, 4.0], [occurred, 3.0, 4.0]])
        self.assertTrue(all(not values["events"] for cell, values in cells.items() if cell != assigned))
        prepare_catalog(self.storage, [second, first, second], self.output)
        self.assertEqual(self.output.read_bytes(), initial)

    def test_corrupt_leaf_leaves_existing_output_intact(self) -> None:
        batch = self._commit([event("example", _TIME, _FIRST, 4.0)])
        uri = f"control/committed/{batch}.json"
        manifest = json.loads(self.storage.read(uri))
        raw = self.root / manifest["partitions"][0]["path"]
        prepare_catalog(self.storage, [batch], self.output)
        initial = self.output.read_bytes()

        raw.write_bytes(raw.read_bytes() + b" ")
        with self.assertRaises(ManifestError):
            prepare_catalog(self.storage, [batch], self.output)
        self.assertEqual(self.output.read_bytes(), initial)
        self.assertEqual(list(self.output.parent.iterdir()), [self.output])

    def test_outside_development_manifest_is_rejected_before_reading_payloads(self) -> None:
        batch = self._commit([], _HOLDOUT, _HOLDOUT + timedelta(days=1))
        with patch.object(self.storage, "read", wraps=self.storage.read) as read, self.assertRaises(EdaError):
            prepare_catalog(self.storage, [batch], self.output)
        read.assert_called_once_with(f"control/committed/{batch}.json")
        self.assertFalse(self.output.exists())
