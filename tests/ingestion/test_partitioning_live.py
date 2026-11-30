"""Opt-in bounded LIVE partitioning check (SEISMOSCOPE_LIVE_TESTS=1).

1. One month (2024-01) with production thresholds: coverage and count/feature agreement.
2. One week (2024-01-01..08) with a forced tiny split threshold, compared against a
   single unsplit query of the same week: identical ID sets, no duplicates.
Roughly 10-30 small requests. Prints observed values; no hardcoded source counts.
"""

from __future__ import annotations

import json
import os
import unittest
from datetime import UTC, datetime

from ingestion.clients.usgs import USGSClient
from ingestion.config import IngestionConfig, historical_filters
from ingestion.partitioning import Partitioner, TimeWindow, verify_coverage

LIVE = os.environ.get("SEISMOSCOPE_LIVE_TESTS") == "1"
UTC = UTC


def ids_of(raw: bytes) -> list[str]:
    return [f["id"] for f in json.loads(raw)["features"]] if raw else []


@unittest.skipUnless(LIVE, "live USGS test; set SEISMOSCOPE_LIVE_TESTS=1 to run")
class LivePartitioningTest(unittest.TestCase):
    def setUp(self) -> None:
        self.config = IngestionConfig()
        self.client = USGSClient(config=self.config)
        self.factory = lambda s, e: historical_filters(s, e, self.config)

    def test_one_month_production_thresholds(self) -> None:
        requested = TimeWindow.from_datetimes(datetime(2024, 1, 1, tzinfo=UTC), datetime(2024, 2, 1, tzinfo=UTC))
        extraction = Partitioner(self.client).extract("backfill", requested, self.factory)
        verify_coverage(requested, extraction.windows)
        for leaf in extraction.leaves:
            print(
                f"\nLIVE month leaf {leaf.leaf_id}: preflight={leaf.count_preflight} "
                f"features={leaf.feature_count} attempts={leaf.partition_attempts} sha256={leaf.query.sha256}"
            )
            self.assertEqual(leaf.count_preflight, leaf.feature_count)
        ids = [i for leaf in extraction.leaves for i in ids_of(leaf.query.raw_bytes)]
        self.assertEqual(len(ids), len(set(ids)))

    def test_forced_split_matches_unsplit_query(self) -> None:
        requested = TimeWindow.from_datetimes(datetime(2024, 1, 1, tzinfo=UTC), datetime(2024, 1, 8, tzinfo=UTC))
        whole = self.client.query(self.factory(requested.start, requested.api_end_inclusive))
        split = Partitioner(self.client, split_threshold=2, api_limit=20_000).extract(
            "backfill", requested, self.factory
        )
        verify_coverage(requested, split.windows)
        split_ids = [i for leaf in split.leaves for i in ids_of(leaf.query.raw_bytes)]
        print(
            f"\nLIVE forced split: unsplit_features={whole.feature_count} leaves={len(split.leaves)} "
            f"splits={split.split_count} split_features={split.raw_record_count}"
        )
        self.assertEqual(len(split_ids), len(set(split_ids)), "event returned by two leaves")
        self.assertEqual(set(split_ids), set(ids_of(whole.raw_bytes)))


if __name__ == "__main__":
    unittest.main()
