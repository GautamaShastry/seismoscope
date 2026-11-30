"""Opt-in bounded LIVE check against the public USGS FDSN service.

Skipped unless SEISMOSCOPE_LIVE_TESTS=1. Makes at most four small requests:
count + query for one day (M2.5+, study area), and count + query for a tiny
window filtered to M9+ (expected empty, verifying nodata=204 behavior).
Prints observed values as evidence; it does not hardcode source counts.
"""

from __future__ import annotations

import json
import os
import unittest
from datetime import datetime, timezone

from ingestion.clients.usgs import USGSClient, sha256_hex
from ingestion.config import IngestionConfig, QueryFilters, historical_filters

LIVE = os.environ.get("SEISMOSCOPE_LIVE_TESTS") == "1"
UTC = timezone.utc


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
            "\nLIVE one-day: url=%s status=%s count_preflight=%s features=%s metadata_count=%s bytes=%s sha256=%s retrieved_at=%s"
            % (result.url, result.status, count.count, result.feature_count, result.metadata_count,
               len(result.raw_bytes), result.sha256, result.retrieved_at.isoformat())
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
            "\nLIVE empty window: count_status=%s count=%s count_body=%r query_status=%s bytes=%s metadata_count=%s"
            % (count.status, count.count, count.raw_bytes[:80], result.status, len(result.raw_bytes),
               result.metadata_count)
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
