"""USGS FDSN event web-service client.

Responsibilities (ING-001):
- transport with bounded retries (this client is the single retry owner),
- exact preservation of the HTTP entity body (``response.content``: the body
  after transfer/content decoding by ``requests``, not compressed wire bytes),
- SHA256 of those exact bytes,
- count parsing and GeoJSON envelope validation, kept separate from transport.

It does not partition, persist, deduplicate or interpret individual events.
Missing per-event fields are retained untouched for later quarantine.

Logs and error messages carry endpoint, status, attempt and query parameters
(public filters only), never response bodies.
"""

from __future__ import annotations

import hashlib
import json
import logging
import random
import re
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from typing import Any, Protocol, TypeGuard

import requests
from requests.adapters import HTTPAdapter

from ingestion.config import IngestionConfig, QueryFilters

LOGGER = logging.getLogger("ingestion.usgs")

RETRYABLE_STATUSES = frozenset({429, 500, 502, 503, 504})
SUCCESS_STATUSES = frozenset({200, 204})

# Transient transport failures. ``requests.Timeout`` covers connect and read
# timeouts; ChunkedEncodingError covers a connection dropped mid-body.
TRANSIENT_EXCEPTIONS: tuple[type[BaseException], ...] = (
    requests.Timeout,
    requests.ConnectionError,
    requests.exceptions.ChunkedEncodingError,
)


# --------------------------------------------------------------------------
# Errors
# --------------------------------------------------------------------------


class USGSClientError(Exception):
    """Base class. Messages never include response bodies."""

    def __init__(
        self,
        message: str,
        *,
        endpoint: str,
        status: int | None = None,
        attempts: int = 0,
    ) -> None:
        detail = f"{message} [endpoint={endpoint} status={status} attempts={attempts}]"
        super().__init__(detail)
        self.endpoint = endpoint
        self.status = status
        self.attempts = attempts


class UnexpectedStatusError(USGSClientError):
    """Non-retryable HTTP status (e.g. 400, 404). Never treated as empty or a split signal."""


class MalformedResponseError(USGSClientError):
    """Body does not satisfy the count or GeoJSON contract."""


class RetriesExhaustedError(USGSClientError):
    """All attempts failed with transient errors."""


class DeadlineExceededError(USGSClientError):
    """The overall deadline does not allow another attempt or wait."""


class TransportError(USGSClientError):
    """Non-transient request failure (e.g. invalid URL)."""


# --------------------------------------------------------------------------
# Results
# --------------------------------------------------------------------------


@dataclass(frozen=True)
class _Fetched:
    status: int
    raw_bytes: bytes
    url: str
    params: Mapping[str, str]
    retrieved_at: datetime
    attempts: int
    sha256: str


@dataclass(frozen=True)
class CountResult:
    count: int
    status: int
    url: str
    params: Mapping[str, str]
    retrieved_at: datetime
    attempts: int
    raw_bytes: bytes
    sha256: str


@dataclass(frozen=True)
class QueryResult:
    status: int
    url: str
    params: Mapping[str, str]
    retrieved_at: datetime
    attempts: int
    raw_bytes: bytes
    sha256: str
    feature_count: int
    metadata_count: int | None

    @property
    def is_empty(self) -> bool:
        return self.feature_count == 0


@dataclass(frozen=True)
class EventDetailResult(_Fetched):
    """Exact event lookup, including its untouched response and parsed feature."""

    feature: dict[str, object] | None


def is_event_id(value: object) -> TypeGuard[str]:
    return isinstance(value, str) and re.fullmatch(r"[A-Za-z0-9_.:-]{1,128}", value) is not None


# --------------------------------------------------------------------------
# Pure parsing / validation (no transport)
# --------------------------------------------------------------------------


def sha256_hex(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _is_strict_int(value: object) -> TypeGuard[int]:
    return isinstance(value, int) and not isinstance(value, bool)


def _decode_json(raw: bytes, endpoint: str, status: int, attempts: int) -> Any:
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise MalformedResponseError(
            f"body is not valid UTF-8 (byte offset {exc.start})",
            endpoint=endpoint,
            status=status,
            attempts=attempts,
        ) from None
    try:
        return json.loads(text)
    except json.JSONDecodeError as exc:
        raise MalformedResponseError(
            f"invalid JSON ({exc.msg} at char {exc.pos})",
            endpoint=endpoint,
            status=status,
            attempts=attempts,
        ) from None


def parse_count_body(raw: bytes, *, endpoint: str = "count", status: int = 200, attempts: int = 0) -> int:
    """Parse a /count body: GeoJSON ``{"count": N, ...}`` or plain-text integer."""
    stripped = raw.strip()
    if stripped.isdigit():
        return int(stripped)
    if not stripped:
        raise MalformedResponseError("empty count body", endpoint=endpoint, status=status, attempts=attempts)
    payload = _decode_json(raw, endpoint, status, attempts)
    if not isinstance(payload, dict) or "count" not in payload:
        raise MalformedResponseError(
            "count body lacks a 'count' field", endpoint=endpoint, status=status, attempts=attempts
        )
    count = payload["count"]
    if _is_strict_int(count) and count >= 0:
        return count
    raise MalformedResponseError(
        "count is not a non-negative integer", endpoint=endpoint, status=status, attempts=attempts
    )


def validate_feature_collection(
    raw: bytes, *, endpoint: str = "query", status: int = 200, attempts: int = 0
) -> tuple[int, int | None]:
    """Validate the GeoJSON envelope; return (feature_count, metadata_count).

    Only the envelope is checked. Individual features must be JSON objects but
    their properties may be incomplete; they are retained for quarantine later.
    """
    if not raw.strip():
        raise MalformedResponseError("empty body with status 200", endpoint=endpoint, status=status, attempts=attempts)
    payload = _decode_json(raw, endpoint, status, attempts)
    if not isinstance(payload, dict) or payload.get("type") != "FeatureCollection":
        raise MalformedResponseError(
            "not a GeoJSON FeatureCollection", endpoint=endpoint, status=status, attempts=attempts
        )
    features = payload.get("features")
    if not isinstance(features, list):
        raise MalformedResponseError("'features' is not a list", endpoint=endpoint, status=status, attempts=attempts)
    for index, feature in enumerate(features):
        if not isinstance(feature, dict):
            raise MalformedResponseError(
                f"feature {index} is not an object", endpoint=endpoint, status=status, attempts=attempts
            )
    metadata_count: int | None = None
    if "metadata" in payload:
        metadata = payload["metadata"]
        if not isinstance(metadata, dict):
            raise MalformedResponseError(
                "'metadata' is not an object", endpoint=endpoint, status=status, attempts=attempts
            )
        if "count" in metadata:
            metadata_count = metadata["count"]
            if not _is_strict_int(metadata_count) or metadata_count < 0:
                raise MalformedResponseError(
                    "metadata.count is not a non-negative integer", endpoint=endpoint, status=status, attempts=attempts
                )
            if metadata_count != len(features):
                raise MalformedResponseError(
                    f"metadata.count {metadata_count} != feature count {len(features)}",
                    endpoint=endpoint,
                    status=status,
                    attempts=attempts,
                )
    return len(features), metadata_count


def parse_event_feature(raw: bytes, *, attempts: int = 0) -> dict[str, object]:
    """Parse the single feature from an exact GeoJSON lookup."""
    payload = _decode_json(raw, "event_detail", 200, attempts)
    if (
        isinstance(payload, dict)
        and payload.get("type") == "FeatureCollection"
        and validate_feature_collection(raw, endpoint="event_detail", attempts=attempts)[0] == 1
    ):
        payload = payload["features"][0]
    if not isinstance(payload, dict) or payload.get("type") != "Feature":
        raise MalformedResponseError(
            "exact lookup did not return a single GeoJSON feature",
            endpoint="event_detail",
            status=200,
            attempts=attempts,
        )
    return payload


def parse_retry_after(value: str | None, now: datetime) -> float | None:
    """Seconds to wait from a Retry-After header (delta-seconds or HTTP-date).

    Returns None when absent or unparseable (caller falls back to backoff).
    """
    if value is None:
        return None
    value = value.strip()
    if value.isdigit():
        return float(int(value))
    try:
        when = parsedate_to_datetime(value)
    except (TypeError, ValueError, IndexError):
        return None
    if when.tzinfo is None:
        when = when.replace(tzinfo=UTC)
    return max(0.0, (when - now).total_seconds())


class HttpSession(Protocol):
    """The part of ``requests.Session`` the client uses; real sessions and test doubles both fit."""

    @property
    def adapters(self) -> Mapping[str, Any]: ...

    def get(
        self,
        url: str,
        *,
        params: dict[str, str],
        timeout: tuple[float, float],
        headers: dict[str, str],
    ) -> requests.Response: ...


def _session_has_nested_retries(session: HttpSession) -> bool:
    for adapter in session.adapters.values():
        if isinstance(adapter, HTTPAdapter):
            retries = adapter.max_retries
            total = getattr(retries, "total", retries)
            connect = getattr(retries, "connect", None)
            status_forcelist = getattr(retries, "status_forcelist", None)
            if total not in (0, False, None) or connect not in (0, False, None) or status_forcelist:
                return True
    return False


def _default_session() -> requests.Session:
    session = requests.Session()
    adapter = HTTPAdapter(max_retries=0)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    return session


# --------------------------------------------------------------------------
# Client
# --------------------------------------------------------------------------


class USGSClient:
    """Injectable USGS FDSN event client.

    Args:
        session: ``requests.Session``-compatible object. Must not perform its
            own retries; a session with urllib3 retries configured is rejected.
        config: ingestion configuration (base URL, HTTP policy, API limit).
        utcnow: wall clock returning aware UTC datetimes (retrieval timestamps,
            Retry-After dates).
        monotonic: monotonic clock in seconds (deadlines).
        sleep: sleep function (injectable for tests).
        rng: random source for backoff jitter.
        logger: logger for structured, body-free messages.
    """

    def __init__(
        self,
        session: HttpSession | None = None,
        *,
        config: IngestionConfig | None = None,
        utcnow: Callable[[], datetime] | None = None,
        monotonic: Callable[[], float] | None = None,
        sleep: Callable[[float], None] | None = None,
        rng: random.Random | None = None,
        logger: logging.Logger | None = None,
    ) -> None:
        self._session = session if session is not None else _default_session()
        if _session_has_nested_retries(self._session):
            raise ValueError("session adapters must not retry; USGSClient is the single retry owner")
        self._config = config or IngestionConfig()
        self._policy = self._config.http
        self._utcnow = utcnow or (lambda: datetime.now(UTC))
        self._monotonic = monotonic or time.monotonic
        self._sleep = sleep or time.sleep
        self._rng = rng or random.Random()
        self._log = logger or LOGGER

    # -- public API -------------------------------------------------------

    def count(self, filters: QueryFilters, *, deadline: float | None = None) -> CountResult:
        """Preflight count for the given explicit filters."""
        params = {**filters.to_params(), "format": "geojson"}
        fetched = self._get("count", params, deadline)
        if fetched.status == 204:
            self._require_empty_204(fetched, "count")
            count = 0
        else:
            count = parse_count_body(
                fetched.raw_bytes, endpoint="count", status=fetched.status, attempts=fetched.attempts
            )
        self._log.info(
            "usgs count ok status=%d attempts=%d count=%d",
            fetched.status,
            fetched.attempts,
            count,
            extra={"endpoint": "count", "status": fetched.status, "attempts": fetched.attempts, "count": count},
        )
        return CountResult(
            count=count,
            status=fetched.status,
            url=fetched.url,
            params=fetched.params,
            retrieved_at=fetched.retrieved_at,
            attempts=fetched.attempts,
            raw_bytes=fetched.raw_bytes,
            sha256=fetched.sha256,
        )

    def query(self, filters: QueryFilters, *, deadline: float | None = None) -> QueryResult:
        """GeoJSON event query. 204 is a successful empty result with zero bytes."""
        params = {
            **filters.to_params(),
            "format": "geojson",
            "orderby": "time-asc",
            "limit": str(self._config.api_limit),
            "nodata": "204",
        }
        fetched = self._get("query", params, deadline)
        if fetched.status == 204:
            self._require_empty_204(fetched, "query")
            feature_count, metadata_count = 0, None
        else:
            feature_count, metadata_count = validate_feature_collection(
                fetched.raw_bytes, endpoint="query", status=fetched.status, attempts=fetched.attempts
            )
        self._log.info(
            "usgs query ok status=%d attempts=%d features=%d bytes=%d",
            fetched.status,
            fetched.attempts,
            feature_count,
            len(fetched.raw_bytes),
            extra={
                "endpoint": "query",
                "status": fetched.status,
                "attempts": fetched.attempts,
                "feature_count": feature_count,
                "bytes": len(fetched.raw_bytes),
                "sha256": fetched.sha256,
            },
        )
        return QueryResult(
            status=fetched.status,
            url=fetched.url,
            params=fetched.params,
            retrieved_at=fetched.retrieved_at,
            attempts=fetched.attempts,
            raw_bytes=fetched.raw_bytes,
            sha256=fetched.sha256,
            feature_count=feature_count,
            metadata_count=metadata_count,
        )

    def event_detail(
        self,
        event_id: str,
        *,
        include_deleted: bool = False,
        deadline: float | None = None,
    ) -> EventDetailResult:
        """Look up exactly one ID without spatial, occurrence, magnitude, or type filters."""
        if not is_event_id(event_id):
            raise ValueError("invalid source event ID")
        params = {"eventid": event_id, "format": "geojson"}
        if include_deleted:
            params["includedeleted"] = "true"
        fetched = self._get("query", params, deadline, additional_statuses=(404, 409))
        if fetched.status == 204:
            self._require_empty_204(fetched, "event_detail")
        feature = parse_event_feature(fetched.raw_bytes, attempts=fetched.attempts) if fetched.status == 200 else None
        return EventDetailResult(
            fetched.status,
            fetched.raw_bytes,
            fetched.url,
            fetched.params,
            fetched.retrieved_at,
            fetched.attempts,
            fetched.sha256,
            feature,
        )

    # -- internals --------------------------------------------------------

    @staticmethod
    def _require_empty_204(fetched: _Fetched, endpoint: str) -> None:
        if fetched.raw_bytes:
            raise MalformedResponseError(
                "status 204 with non-empty body", endpoint=endpoint, status=204, attempts=fetched.attempts
            )

    def _backoff(self, attempt: int) -> float:
        ceiling = min(self._policy.backoff_cap_s, self._policy.backoff_base_s * (2 ** (attempt - 1)))
        return self._rng.uniform(0.0, ceiling)

    def _get(
        self,
        endpoint: str,
        params: Mapping[str, str],
        deadline: float | None,
        *,
        additional_statuses: tuple[int, ...] = (),
    ) -> _Fetched:
        url = self._config.base_url + endpoint
        frozen_params = dict(params)
        prepared_url = requests.Request("GET", url, params=frozen_params).prepare().url or url
        own_deadline = self._monotonic() + self._policy.request_deadline_s
        effective_deadline = own_deadline if deadline is None else min(own_deadline, deadline)
        headers = {"User-Agent": self._policy.user_agent, "Accept": "application/json, text/plain"}

        attempt = 0
        while True:
            attempt += 1
            remaining = effective_deadline - self._monotonic()
            if remaining <= 0:
                raise DeadlineExceededError("deadline reached before attempt", endpoint=endpoint, attempts=attempt - 1)
            timeout = (
                min(self._policy.connect_timeout_s, remaining),
                min(self._policy.read_timeout_s, remaining),
            )
            retry_after: float | None = None
            status: int | None = None
            try:
                response = self._session.get(url, params=frozen_params, timeout=timeout, headers=headers)
            except TRANSIENT_EXCEPTIONS as exc:
                reason = type(exc).__name__
            except requests.RequestException as exc:
                raise TransportError(
                    f"request failed ({type(exc).__name__})", endpoint=endpoint, attempts=attempt
                ) from None
            else:
                status = response.status_code
                if status in SUCCESS_STATUSES or status in additional_statuses:
                    raw = response.content  # exact entity body; never re-serialized
                    if self._monotonic() >= effective_deadline:
                        response.close()
                        raise DeadlineExceededError(
                            "deadline reached before accepting response",
                            endpoint=endpoint,
                            status=status,
                            attempts=attempt,
                        )
                    return _Fetched(
                        status=status,
                        raw_bytes=raw,
                        url=prepared_url,
                        params=frozen_params,
                        retrieved_at=self._utcnow(),
                        attempts=attempt,
                        sha256=sha256_hex(raw),
                    )
                if status not in RETRYABLE_STATUSES:
                    response.close()
                    raise UnexpectedStatusError(
                        "unexpected HTTP status", endpoint=endpoint, status=status, attempts=attempt
                    )
                retry_after = parse_retry_after(response.headers.get("Retry-After"), self._utcnow())
                response.close()
                reason = f"HTTP {status}"

            if attempt >= self._policy.max_attempts:
                raise RetriesExhaustedError(
                    f"retries exhausted (last: {reason})", endpoint=endpoint, status=status, attempts=attempt
                )
            delay = retry_after if retry_after is not None else self._backoff(attempt)
            if self._monotonic() + delay >= effective_deadline:
                raise DeadlineExceededError(
                    f"retry wait {delay:.1f}s would exceed deadline (last: {reason})",
                    endpoint=endpoint,
                    status=status,
                    attempts=attempt,
                )
            self._log.warning(
                "usgs transient failure; retrying endpoint=%s reason=%s attempt=%d delay_s=%.3f",
                endpoint,
                reason,
                attempt,
                delay,
                extra={
                    "endpoint": endpoint,
                    "reason": reason,
                    "attempt": attempt,
                    "delay_s": round(delay, 3),
                    "retry_after": retry_after is not None,
                },
            )
            self._sleep(delay)
