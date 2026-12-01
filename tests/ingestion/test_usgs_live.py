"""Opt-in bounded LIVE check against the public USGS FDSN service.

Skipped unless SEISMOSCOPE_LIVE_TESTS=1. Makes at most four small requests:
count + query for one day (all magnitudes, study area), and count + query for a tiny
window filtered to M9+ (expected empty, verifying nodata=204 behavior).
Prints observed values as evidence; it does not hardcode source counts.
"""

from __future__ import annotations

import json
import os
import unittest
from datetime import UTC, datetime

from ingestion.clients.usgs import USGSClient, sha256_hex
from ingestion.config import IngestionConfig, QueryFilters, historical_filters

LIVE = os.environ.get("SEISMOSCOPE_LIVE_TESTS") == "1"
UTC = UTC


@unittest.skipUnless(LIVE, "live USGS test; set SEISMOSCOPE_LIVE_TESTS=1 to run")
class LiveUsgsContractTest(unittest.TestCase):
    def setUp(self) -> None:
        self.config = IngestionConfig()
        self.client = USGSClient(config=self.config)

    def test_one_day_count_matches_query(self) -> None:
        start = datetime(2024, 1, 1, tzinfo=UTC)
        end = datetime(2024, 1, 1, 23, 59, 59, 999000, tzinfo=UTC)
        filters = historical_filters(start, end, self.config)

        count = self.client.count(filters)
        result = self.client.query(filters)

        print(
            f"\nLIVE one-day: url={result.url} status={result.status} count_preflight={count.count} "
            f"features={result.feature_count} metadata_count={result.metadata_count} "
            f"bytes={len(result.raw_bytes)} sha256={result.sha256} retrieved_at={result.retrieved_at.isoformat()}"
        )
        self.assertIn(result.status, (200, 204))
        self.assertEqual(result.sha256, sha256_hex(result.raw_bytes))
        # Moving catalog: a mismatch is possible in principle; report it rather than hide it.
        self.assertEqual(count.count, result.feature_count, "count/query mismatch (catalog may have moved)")
        if result.status == 200:
            times = [f["properties"]["time"] for f in json.loads(result.raw_bytes)["features"]]
            self.assertEqual(times, sorted(times), "orderby=time-asc not honored")

    def test_empty_window_is_successful_empty(self) -> None:
        """Observed 2026-11-29: with format=geojson USGS ignores nodata and returns
        200 + empty FeatureCollection. Both that and 204/empty-body are accepted as
        successful empty results; the observed form is printed as evidence."""
        start = datetime(2024, 1, 1, tzinfo=UTC)
        end = datetime(2024, 1, 1, 0, 59, 59, 999000, tzinfo=UTC)
        filters = QueryFilters(starttime=start, endtime=end, area=self.config.area, min_magnitude=9.0)

        count = self.client.count(filters)
        result = self.client.query(filters)

        print(
            f"\nLIVE empty window: count_status={count.status} count={count.count} "
            f"count_body={count.raw_bytes[:80]!r} query_status={result.status} "
            f"bytes={len(result.raw_bytes)} metadata_count={result.metadata_count}"
        )
        self.assertEqual(count.count, 0)
        self.assertEqual(result.feature_count, 0)
        if result.status == 204:
            self.assertEqual(result.raw_bytes, b"")
        else:
            self.assertEqual(result.status, 200)
            self.assertEqual(json.loads(result.raw_bytes)["features"], [])


if __name__ == "__main__":
    unittest.main()
