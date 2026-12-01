"""Configuration and filter tests (no network)."""

from __future__ import annotations

import unittest
from datetime import UTC, datetime, timedelta, timezone

from ingestion.config import (
    ConfigError,
    HttpPolicy,
    IngestionConfig,
    QueryFilters,
    StudyArea,
    format_api_time,
    historical_filters,
    require_utc,
    revision_filters,
)

UTC = UTC
START = datetime(2024, 1, 1, tzinfo=UTC)
END = datetime(2024, 1, 31, 23, 59, 59, 999000, tzinfo=UTC)


class UtcValidationTests(unittest.TestCase):
    def test_naive_datetime_rejected(self) -> None:
        with self.assertRaises(ConfigError):
            require_utc(datetime(2024, 1, 1), "t")

    def test_non_utc_offset_rejected(self) -> None:
        with self.assertRaises(ConfigError):
            require_utc(datetime(2024, 1, 1, tzinfo=timezone(timedelta(hours=-8))), "t")

    def test_sub_millisecond_rejected_not_truncated(self) -> None:
        with self.assertRaises(ConfigError):
            require_utc(datetime(2024, 1, 1, 0, 0, 0, 1500, tzinfo=UTC), "t")

    def test_non_datetime_rejected(self) -> None:
        with self.assertRaises(ConfigError):
            require_utc("2024-01-01", "t")  # type: ignore[arg-type]

    def test_format_has_explicit_milliseconds(self) -> None:
        self.assertEqual(format_api_time(START), "2024-01-01T00:00:00.000")
        self.assertEqual(format_api_time(END), "2024-01-31T23:59:59.999")


class StudyAreaTests(unittest.TestCase):
    def test_defaults_match_frozen_spec(self) -> None:
        area = StudyArea()
        self.assertEqual(
            area.to_params(),
            {"minlatitude": "32.0", "maxlatitude": "42.0", "minlongitude": "-125.0", "maxlongitude": "-114.0"},
        )

    def test_invalid_bounds_rejected(self) -> None:
        for kwargs in (
            {"min_latitude": 42.0, "max_latitude": 32.0},
            {"min_latitude": -91.0},
            {"max_longitude": 181.0},
            {"min_longitude": float("nan")},
            {"max_latitude": True},
        ):
            with self.subTest(kwargs=kwargs), self.assertRaises(ConfigError):
                StudyArea(**kwargs)


class PolicyAndConfigTests(unittest.TestCase):
    def test_http_defaults_match_spec(self) -> None:
        policy = HttpPolicy()
        self.assertEqual((policy.connect_timeout_s, policy.read_timeout_s, policy.max_attempts), (10.0, 90.0, 5))

    def test_attempts_bounded_by_spec(self) -> None:
        for bad in (0, 6, True, 2.5):
            with self.subTest(bad=bad), self.assertRaises(ConfigError):
                HttpPolicy(max_attempts=bad)  # type: ignore[arg-type]

    def test_non_positive_timeouts_rejected(self) -> None:
        with self.assertRaises(ConfigError):
            HttpPolicy(read_timeout_s=0)

    def test_ingestion_defaults_match_spec(self) -> None:
        config = IngestionConfig()
        self.assertEqual(config.historical_start, datetime(2000, 1, 1, tzinfo=UTC))
        self.assertEqual(config.historical_min_magnitude, 2.5)
        self.assertEqual((config.split_threshold, config.api_limit), (19_000, 20_000))
        self.assertEqual(config.update_overlap, timedelta(hours=72))
        self.assertEqual(config.occurrence_overlap, timedelta(days=7))

    def test_invalid_config_rejected(self) -> None:
        for kwargs in (
            {"base_url": "http://earthquake.usgs.gov/fdsnws/event/1/"},
            {"base_url": "https://earthquake.usgs.gov/fdsnws/event/1"},
            {"historical_start": datetime(2000, 1, 1)},
            {"split_threshold": 20_000},
            {"event_type": "  "},
            {"update_overlap": timedelta(hours=-1)},
        ):
            with self.subTest(kwargs=kwargs), self.assertRaises(ConfigError):
                IngestionConfig(**kwargs)


class FilterTests(unittest.TestCase):
    def test_historical_filters_add_magnitude_and_type(self) -> None:
        params = historical_filters(START, END, IngestionConfig()).to_params()
        self.assertEqual(params["minmagnitude"], "2.5")
        self.assertEqual(params["eventtype"], "earthquake")
        self.assertEqual(params["starttime"], "2024-01-01T00:00:00.000")
        self.assertEqual(params["endtime"], "2024-01-31T23:59:59.999")
        self.assertNotIn("updatedafter", params)

    def test_explicit_all_magnitude_filters_keep_event_type_and_bounds(self) -> None:
        default = historical_filters(START, END, IngestionConfig()).to_params()
        expected = {key: value for key, value in default.items() if key != "minmagnitude"}
        candidate = historical_filters(START, END, IngestionConfig(historical_min_magnitude=None)).to_params()
        self.assertEqual(candidate, expected)

    def test_revision_filters_have_no_magnitude_or_type(self) -> None:
        updated = datetime(2024, 2, 1, 8, tzinfo=UTC)
        params = revision_filters(START, END, updated, IngestionConfig(), include_deleted="true").to_params()
        self.assertNotIn("minmagnitude", params)
        self.assertNotIn("maxmagnitude", params)
        self.assertNotIn("eventtype", params)
        self.assertEqual(params["updatedafter"], "2024-02-01T08:00:00.000")
        self.assertEqual(params["includedeleted"], "true")
        self.assertEqual(params["minlatitude"], "32.0")

    def test_plain_filters_add_nothing_implicitly(self) -> None:
        params = QueryFilters(starttime=START, endtime=END, area=StudyArea()).to_params()
        self.assertEqual(
            set(params),
            {"starttime", "endtime", "minlatitude", "maxlatitude", "minlongitude", "maxlongitude"},
        )

    def test_inverted_range_rejected(self) -> None:
        with self.assertRaises(ConfigError):
            QueryFilters(starttime=END, endtime=START, area=StudyArea())

    def test_invalid_optional_values_rejected(self) -> None:
        for kwargs in (
            {"min_magnitude": float("inf")},
            {"event_type": ""},
            {"updated_after": datetime(2024, 1, 1)},
            {"include_deleted": "yes"},
        ):
            with self.subTest(kwargs=kwargs), self.assertRaises(ConfigError):
                QueryFilters(starttime=START, endtime=END, area=StudyArea(), **kwargs)


if __name__ == "__main__":
    unittest.main()
