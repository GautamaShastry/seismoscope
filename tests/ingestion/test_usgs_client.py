"""USGS client tests. All HTTP is faked; no network access.

Covers the client portions of T01 (exact bytes/checksum/count), T02 (204
empty), T06 (429/5xx/timeout bounded retry) and T07 (malformed/unexpected).
"""

from __future__ import annotations

import io
import json
import logging
import random
import unittest
from datetime import UTC, datetime, timedelta
from typing import Any
from unittest import mock

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from ingestion.clients.usgs import (
    DeadlineExceededError,
    MalformedResponseError,
    RetriesExhaustedError,
    TransportError,
    UnexpectedStatusError,
    USGSClient,
    parse_count_body,
    parse_retry_after,
    sha256_hex,
    validate_feature_collection,
)
from ingestion.config import HttpPolicy, IngestionConfig, QueryFilters, historical_filters, revision_filters
from tests.ingestion import synthetic_fixtures as fx

UTC = UTC
NOW = datetime(2026, 11, 29, 8, 0, 0, tzinfo=UTC)
START = datetime(2024, 1, 1, tzinfo=UTC)
END = datetime(2024, 1, 1, 23, 59, 59, 999000, tzinfo=UTC)
BODY_MARKER = "BODY-MARKER-MUST-NOT-BE-LOGGED"


def make_response(status: int, body: bytes = b"", headers: dict[str, str] | None = None) -> requests.Response:
    response = requests.Response()
    response.status_code = status
    response._content = body  # exact entity body as requests exposes it
    response.raw = io.BytesIO(body)  # real responses always carry a raw stream
    response.headers.update(headers or {})
    return response


Outcome = requests.Response | BaseException


class FakeSession:
    """Session double: returns queued responses/exceptions, records calls."""

    def __init__(self, *outcomes: Outcome) -> None:
        self.outcomes = list(outcomes)
        self.calls: list[dict[str, Any]] = []
        self.adapters: dict[str, Any] = {}

    def get(self, url: str, **kwargs: Any) -> requests.Response:
        self.calls.append({"url": url, **kwargs})
        if not self.outcomes:
            raise AssertionError("unexpected extra request")
        outcome = self.outcomes.pop(0)
        if isinstance(outcome, BaseException):
            raise outcome
        return outcome


class FakeClock:
    """Monotonic + wall clock advanced only by sleep()."""

    def __init__(self) -> None:
        self.mono = 1000.0
        self.sleeps: list[float] = []

    def monotonic(self) -> float:
        return self.mono

    def utcnow(self) -> datetime:
        return NOW + timedelta(seconds=self.mono - 1000.0)

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.mono += seconds


def make_client(session: FakeSession, clock: FakeClock | None = None, **policy: Any) -> tuple[USGSClient, FakeClock]:
    clock = clock or FakeClock()
    config = IngestionConfig(http=HttpPolicy(**policy)) if policy else IngestionConfig()
    client = USGSClient(
        session,  # type: ignore[arg-type]
        config=config,
        utcnow=clock.utcnow,
        monotonic=clock.monotonic,
        sleep=clock.sleep,
        rng=random.Random(1234),
    )
    return client, clock


def hist_filters() -> QueryFilters:
    return historical_filters(START, END, IngestionConfig())


class ExactBytesTests(unittest.TestCase):
    """T01 client portion."""

    def test_valid_response_preserves_exact_bytes_and_checksum(self) -> None:
        session = FakeSession(make_response(200, fx.SYNTHETIC_FEATURE_COLLECTION))
        client, _ = make_client(session)

        result = client.query(hist_filters())

        self.assertIs(type(result.raw_bytes), bytes)
        self.assertEqual(result.raw_bytes, fx.SYNTHETIC_FEATURE_COLLECTION)
        self.assertEqual(result.sha256, sha256_hex(fx.SYNTHETIC_FEATURE_COLLECTION))
        self.assertEqual(result.feature_count, fx.SYNTHETIC_FEATURE_COUNT)
        self.assertEqual(result.metadata_count, fx.SYNTHETIC_FEATURE_COUNT)
        self.assertEqual(result.status, 200)
        self.assertEqual(result.retrieved_at, NOW)
        self.assertEqual(result.attempts, 1)
        # Re-serialization would change the bytes, so equality proves none happened.
        reserialized = json.dumps(json.loads(fx.SYNTHETIC_FEATURE_COLLECTION)).encode("utf-8")
        self.assertNotEqual(reserialized, result.raw_bytes)
        self.assertNotEqual(sha256_hex(reserialized), result.sha256)

    def test_sha256_known_answer(self) -> None:
        self.assertEqual(sha256_hex(b""), "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855")
        self.assertEqual(sha256_hex(b"abc"), "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad")

    def test_query_parameters_explicit_and_nodata_204(self) -> None:
        session = FakeSession(make_response(200, fx.SYNTHETIC_EMPTY_FEATURE_COLLECTION))
        client, _ = make_client(session)

        result = client.query(hist_filters())

        call = session.calls[0]
        self.assertEqual(call["url"], "https://earthquake.usgs.gov/fdsnws/event/1/query")
        params = call["params"]
        self.assertEqual(params["nodata"], "204")
        self.assertEqual(params["format"], "geojson")
        self.assertEqual(params["orderby"], "time-asc")
        self.assertEqual(params["limit"], "20000")
        self.assertEqual(params["starttime"], "2024-01-01T00:00:00.000")
        self.assertEqual(params["endtime"], "2024-01-01T23:59:59.999")
        self.assertEqual(call["timeout"], (10.0, 90.0))
        self.assertEqual(dict(result.params), params)
        self.assertIn("nodata=204", result.url)
        self.assertTrue(result.is_empty)

    def test_revision_query_sends_no_magnitude_or_type(self) -> None:
        session = FakeSession(make_response(204))
        client, _ = make_client(session)
        filters = revision_filters(START, END, START - timedelta(hours=72), IngestionConfig())

        client.query(filters)

        params = session.calls[0]["params"]
        self.assertNotIn("minmagnitude", params)
        self.assertNotIn("eventtype", params)
        self.assertIn("updatedafter", params)


class EmptyResponseTests(unittest.TestCase):
    """T02 client portion."""

    def test_204_is_successful_empty_without_json_parse(self) -> None:
        session = FakeSession(make_response(204, b""))
        client, _ = make_client(session)

        with mock.patch("ingestion.clients.usgs.json.loads", side_effect=AssertionError("parsed")) as loads:
            result = client.query(hist_filters())

        loads.assert_not_called()
        self.assertEqual(result.status, 204)
        self.assertEqual(result.raw_bytes, b"")
        self.assertEqual(result.feature_count, 0)
        self.assertIsNone(result.metadata_count)
        self.assertEqual(result.sha256, sha256_hex(b""))

    def test_204_with_body_is_malformed(self) -> None:
        client, _ = make_client(FakeSession(make_response(204, b"{}")))
        with self.assertRaises(MalformedResponseError):
            client.query(hist_filters())

    def test_empty_200_body_is_malformed(self) -> None:
        client, _ = make_client(FakeSession(make_response(200, b"")))
        with self.assertRaises(MalformedResponseError):
            client.query(hist_filters())


class CountTests(unittest.TestCase):
    def test_count_json_and_text(self) -> None:
        for body in (fx.SYNTHETIC_COUNT_JSON, fx.SYNTHETIC_COUNT_TEXT):
            with self.subTest(body=body):
                session = FakeSession(make_response(200, body))
                client, _ = make_client(session)
                result = client.count(hist_filters())
                self.assertEqual(result.count, 1234)
                self.assertEqual(result.raw_bytes, body)
                self.assertTrue(session.calls[0]["url"].endswith("/count"))

    def test_count_zero_and_204(self) -> None:
        self.assertEqual(parse_count_body(b'{"count":0}'), 0)
        client, _ = make_client(FakeSession(make_response(204)))
        self.assertEqual(client.count(hist_filters()).count, 0)

    def test_malformed_counts_fail(self) -> None:
        for body in (
            b"",
            b"abc",
            b"-1",
            b"1.5",
            b'{"count": -1}',
            b'{"count": 1.5}',
            b'{"count": true}',
            b'{"count": "12"}',
            b'{"total": 3}',
            b"[3]",
            b"\xff\xfe",
        ):
            with self.subTest(body=body), self.assertRaises(MalformedResponseError):
                parse_count_body(body)


class EnvelopeValidationTests(unittest.TestCase):
    """T07 client portion."""

    def test_invalid_bodies_fail(self) -> None:
        cases = {
            "not json": b"<html>oops</html>",
            "truncated": fx.SYNTHETIC_FEATURE_COLLECTION[:-20],
            "invalid utf8": b'{"type":"FeatureCollection","features":[],"x":"\xff"}',
            "wrong type": b'{"type":"Feature","features":[]}',
            "missing features": b'{"type":"FeatureCollection"}',
            "features not list": b'{"type":"FeatureCollection","features":{}}',
            "feature not object": b'{"type":"FeatureCollection","features":[1]}',
            "array top level": b"[]",
            "metadata not object": b'{"type":"FeatureCollection","features":[],"metadata":[]}',
            "metadata count mismatch": b'{"type":"FeatureCollection","features":[{}],"metadata":{"count":2}}',
            "metadata count bool": b'{"type":"FeatureCollection","features":[{}],"metadata":{"count":true}}',
            "metadata count str": b'{"type":"FeatureCollection","features":[],"metadata":{"count":"0"}}',
        }
        for name, body in cases.items():
            with self.subTest(name=name), self.assertRaises(MalformedResponseError):
                validate_feature_collection(body)

    def test_metadata_count_optional_and_missing_event_fields_retained(self) -> None:
        body = b'{"type":"FeatureCollection","features":[{"type":"Feature","properties":{}}]}'
        self.assertEqual(validate_feature_collection(body), (1, None))

    def test_malformed_response_not_retried(self) -> None:
        session = FakeSession(make_response(200, b"{bad"))
        client, clock = make_client(session)
        with self.assertRaises(MalformedResponseError):
            client.query(hist_filters())
        self.assertEqual(len(session.calls), 1)
        self.assertEqual(clock.sleeps, [])


class StatusHandlingTests(unittest.TestCase):
    def test_400_404_and_other_statuses_fail_without_retry(self) -> None:
        for status in (400, 401, 403, 404, 409, 413, 301, 202, 206):
            with self.subTest(status=status):
                session = FakeSession(make_response(status, b"Bad Request: details"))
                client, clock = make_client(session)
                with self.assertRaises(UnexpectedStatusError) as ctx:
                    client.query(hist_filters())
                self.assertEqual(ctx.exception.status, status)
                self.assertEqual(len(session.calls), 1)
                self.assertEqual(clock.sleeps, [])

    def test_non_transient_request_exception_not_retried(self) -> None:
        session = FakeSession(requests.exceptions.InvalidURL("bad"))
        client, _ = make_client(session)
        with self.assertRaises(TransportError):
            client.query(hist_filters())
        self.assertEqual(len(session.calls), 1)


class RetryTests(unittest.TestCase):
    """T06 client portion."""

    def test_429_honors_retry_after_seconds(self) -> None:
        session = FakeSession(
            make_response(429, headers={"Retry-After": "7"}),
            make_response(200, fx.SYNTHETIC_EMPTY_FEATURE_COLLECTION),
        )
        client, clock = make_client(session)
        result = client.query(hist_filters())
        self.assertEqual(clock.sleeps, [7.0])
        self.assertEqual(result.attempts, 2)
        self.assertEqual(result.retrieved_at, NOW + timedelta(seconds=7))

    def test_429_honors_retry_after_http_date(self) -> None:
        session = FakeSession(
            make_response(429, headers={"Retry-After": "Sun, 29 Nov 2026 08:00:12 GMT"}),
            make_response(204),
        )
        client, clock = make_client(session)
        client.query(hist_filters())
        self.assertEqual(clock.sleeps, [12.0])

    def test_retry_after_beyond_deadline_fails_without_sleeping(self) -> None:
        session = FakeSession(make_response(429, headers={"Retry-After": "3600"}))
        client, clock = make_client(session, request_deadline_s=120.0)
        with self.assertRaises(DeadlineExceededError) as ctx:
            client.query(hist_filters())
        self.assertEqual(clock.sleeps, [])
        self.assertEqual(ctx.exception.status, 429)
        self.assertEqual(len(session.calls), 1)

    def test_5xx_then_success(self) -> None:
        session = FakeSession(
            make_response(503), make_response(502), make_response(200, fx.SYNTHETIC_FEATURE_COLLECTION)
        )
        client, clock = make_client(session)
        result = client.query(hist_filters())
        self.assertEqual(result.attempts, 3)
        self.assertEqual(len(clock.sleeps), 2)
        # Full-jitter exponential backoff: within [0, base * 2^(n-1)].
        self.assertTrue(0.0 <= clock.sleeps[0] <= 1.0)
        self.assertTrue(0.0 <= clock.sleeps[1] <= 2.0)

    def test_persistent_failure_stops_after_exactly_five_attempts(self) -> None:
        session = FakeSession(*[make_response(503) for _ in range(5)])
        client, clock = make_client(session)
        with self.assertRaises(RetriesExhaustedError) as ctx:
            client.query(hist_filters())
        self.assertEqual(len(session.calls), 5)
        self.assertEqual(ctx.exception.attempts, 5)
        self.assertEqual(len(clock.sleeps), 4)
        self.assertEqual(session.outcomes, [])

    def test_timeouts_and_connection_errors_are_retried(self) -> None:
        session = FakeSession(
            requests.exceptions.ConnectTimeout("t"),
            requests.exceptions.ReadTimeout("t"),
            requests.exceptions.ConnectionError("c"),
            requests.exceptions.ChunkedEncodingError("c"),
            make_response(204),
        )
        client, _ = make_client(session)
        result = client.query(hist_filters())
        self.assertEqual(result.attempts, 5)

    def test_persistent_timeout_exhausts(self) -> None:
        session = FakeSession(*[requests.exceptions.ReadTimeout("t") for _ in range(5)])
        client, _ = make_client(session)
        with self.assertRaises(RetriesExhaustedError):
            client.query(hist_filters())
        self.assertEqual(len(session.calls), 5)

    def test_deadline_bounds_total_wait_and_shrinks_timeouts(self) -> None:
        session = FakeSession(*[make_response(503, headers={"Retry-After": "20"}) for _ in range(5)])
        client, clock = make_client(session, request_deadline_s=50.0)
        with self.assertRaises(DeadlineExceededError):
            client.query(hist_filters())
        self.assertEqual(clock.sleeps, [20.0, 20.0])
        self.assertLess(sum(clock.sleeps), 50.0)
        self.assertEqual(session.calls[2]["timeout"], (10.0, 10.0))

    def test_caller_deadline_is_respected(self) -> None:
        session = FakeSession(make_response(503, headers={"Retry-After": "5"}))
        client, clock = make_client(session)
        with self.assertRaises(DeadlineExceededError):
            client.query(hist_filters(), deadline=clock.monotonic() + 3.0)
        self.assertEqual(clock.sleeps, [])

    def test_expired_deadline_makes_no_request(self) -> None:
        session = FakeSession()
        client, clock = make_client(session)
        with self.assertRaises(DeadlineExceededError):
            client.query(hist_filters(), deadline=clock.monotonic() - 1.0)
        self.assertEqual(session.calls, [])

    def test_unparseable_retry_after_falls_back_to_backoff(self) -> None:
        self.assertIsNone(parse_retry_after("soon", NOW))
        self.assertIsNone(parse_retry_after(None, NOW))
        self.assertEqual(parse_retry_after("Sun, 29 Nov 2026 07:00:00 GMT", NOW), 0.0)


class NestedRetryTests(unittest.TestCase):
    def test_default_session_has_no_adapter_retries(self) -> None:
        client = USGSClient()
        for adapter in client._session.adapters.values():
            self.assertIsInstance(adapter, HTTPAdapter)
            assert isinstance(adapter, HTTPAdapter)  # narrow for the type checker
            self.assertEqual(adapter.max_retries.total, 0)

    def test_session_with_adapter_retries_rejected(self) -> None:
        session = requests.Session()
        session.mount("https://", HTTPAdapter(max_retries=Retry(total=3, status_forcelist=[503])))
        with self.assertRaises(ValueError):
            USGSClient(session)


class LoggingSafetyTests(unittest.TestCase):
    def test_bodies_never_logged_or_in_errors(self) -> None:
        body = f'{{"error": "{BODY_MARKER}"'.encode()
        cases = [
            FakeSession(make_response(503, BODY_MARKER.encode()), make_response(200, body)),
            FakeSession(make_response(400, BODY_MARKER.encode())),
            FakeSession(make_response(200, f'{{"type":"{BODY_MARKER}","features":[]}}'.encode())),
        ]
        for session in cases:
            client, _ = make_client(session)
            with (
                self.subTest(session=len(session.outcomes)),
                self.assertLogs("ingestion.usgs", level=logging.DEBUG) as logs,
            ):
                logging.getLogger("ingestion.usgs").debug("sentinel")
                with self.assertRaises(Exception) as ctx:
                    client.query(hist_filters())
            rendered = "\n".join(logs.output) + "\n" + "\n".join(repr(record.__dict__) for record in logs.records)
            self.assertNotIn(BODY_MARKER, rendered)
            self.assertNotIn(BODY_MARKER, str(ctx.exception))
            self.assertIsNone(ctx.exception.__cause__)


if __name__ == "__main__":
    unittest.main()
