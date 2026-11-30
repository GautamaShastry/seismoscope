"""Coordinate local occurrence and revision extraction and checkpoint advancement."""

from __future__ import annotations

import hashlib
import json
import re
import time
from collections.abc import Callable, Mapping
from contextlib import AbstractContextManager
from datetime import UTC, datetime
from functools import partial
from typing import Protocol, TypedDict, cast

from ingestion.config import IngestionConfig, historical_filters, require_utc, revision_filters
from ingestion.manifests import CommittedManifest, DeletionCoverage, IncrementalInputs, ManifestStore
from ingestion.partitioning import EventClient, FilterFactory, Partitioner, TimeWindow, normalized_filter_params
from ingestion.storage.base import Storage, VersionConflictError

CHECKPOINT_KEY = "control/checkpoint.json"
DISPATCH_COMPLETED_PREFIX = "control/dispatch/completed"
_CUTOVER_KEY = "control/incremental/cutover.json"


class IncrementalError(Exception):
    """The incremental run could not be safely started or advanced."""


class CoordinatedStorage(Storage, Protocol):
    def coordinator_lock(self) -> AbstractContextManager[None]: ...


class Checkpoint(TypedDict):
    version: str
    last_batch_id: str
    occurrence_watermark: str
    revision_watermark: str
    manifest_uri: str
    pending_dispatch: bool


class IncrementalCoordinator:
    def __init__(
        self,
        storage: CoordinatedStorage,
        client: EventClient,
        config: IngestionConfig,
        *,
        clock: Callable[[], datetime] | None = None,
        monotonic: Callable[[], float] | None = None,
    ) -> None:
        self._storage = storage
        self._config = config
        self._clock = clock or (lambda: datetime.now(UTC))
        self._monotonic = monotonic or time.monotonic
        self._runs = ManifestStore(storage, clock=self._clock, monotonic=self._monotonic)
        self._partitioner = Partitioner(client, split_threshold=config.split_threshold, api_limit=config.api_limit)

    def run(
        self,
        *,
        code_version: str,
        backfill_batch_id: str | None = None,
        deletion_coverage: DeletionCoverage | None = None,
        deadline: float | None = None,
    ) -> CommittedManifest:
        """Start, resume, or replay the next batch while holding the coordinator lock."""
        with self._storage.coordinator_lock():
            self._check_deadline(deadline)
            checkpoint = read_checkpoint(self._storage)
            if checkpoint is None:
                inputs = self._cutover_inputs(backfill_batch_id)
            else:
                previous = self._checkpoint_manifest(checkpoint)
                if checkpoint["pending_dispatch"]:
                    return self._pending(checkpoint, previous, backfill_batch_id, deadline)
                if backfill_batch_id is not None:
                    raise IncrementalError("cutover is already initialized")
                inputs = _checkpoint_inputs(checkpoint)
            batch_id = hashlib.sha256(f"incremental:{inputs['base_batch_id']}".encode()).hexdigest()[:32]
            factories: dict[str, FilterFactory]
            try:
                plan = self._runs.incremental_plan(batch_id)
            except FileNotFoundError:
                cutoff = self._clock()
                cutoff = require_utc(cutoff.replace(microsecond=cutoff.microsecond // 1000 * 1000), "run start")
                inputs["deletion_coverage"] = deletion_coverage or "inclusive"
                requested, streams = self._new_streams(cutoff, inputs)
                self._check_deadline(deadline)
                self._runs.start_incremental(batch_id, requested, streams, inputs, code_version=code_version)
                factories = {name: factory for name, (_, factory) in streams.items()}
            else:
                saved = plan["incremental"]
                inputs["deletion_coverage"] = saved["deletion_coverage"]
                if inputs != saved:
                    raise VersionConflictError("saved incremental batch belongs to a different checkpoint version")
                if deletion_coverage is not None and deletion_coverage != saved["deletion_coverage"]:
                    self._check_deadline(deadline)
                    self._runs.change_deletion_coverage(batch_id, deletion_coverage)
                    inputs["deletion_coverage"] = deletion_coverage
                factories = self._factories(inputs)
            manifest = self._runs.extract(
                batch_id,
                self._partitioner,
                expected_mode="incremental",
                stream_filters=factories,
                deadline=deadline,
            )
            self._check_deadline(deadline)
            self._storage.compare_and_set(
                CHECKPOINT_KEY,
                inputs["checkpoint_version"],
                {
                    "last_batch_id": batch_id,
                    "occurrence_watermark": manifest["started_at"],
                    "revision_watermark": manifest["started_at"],
                    "manifest_uri": _committed_uri(batch_id),
                    "pending_dispatch": True,
                    "dispatch_token": None,
                    "job_run_id": None,
                },
            )
            return manifest

    def _check_deadline(self, deadline: float | None) -> None:
        if deadline is not None and self._monotonic() >= deadline:
            raise IncrementalError("incremental deadline reached; retry to recover the saved batch")

    def _checkpoint_manifest(self, checkpoint: Checkpoint) -> CommittedManifest:
        manifest = self._runs.verify(checkpoint["last_batch_id"])
        if (
            manifest["mode"] != "incremental"
            or "streams" not in manifest
            or _time(manifest["started_at"])
            < max(
                _time(checkpoint["occurrence_watermark"]),
                _time(checkpoint["revision_watermark"]),
            )
        ):
            raise IncrementalError("checkpoint watermarks are not backed by a committed incremental batch")
        start = _time(manifest["coverage"]["start_inclusive"])
        cutoff = _time(manifest["started_at"])
        expected = normalized_filter_params(historical_filters(start, cutoff, self._config))
        if start != self._config.historical_start or manifest["streams"]["occurrence"]["filter_params"] != expected:
            raise IncrementalError("historical scope differs from cutover; a matching full backfill is required")
        return manifest

    def _pending(
        self,
        checkpoint: Checkpoint,
        manifest: CommittedManifest,
        backfill_batch_id: str | None,
        deadline: float | None,
    ) -> CommittedManifest:
        if (
            manifest["started_at"] != checkpoint["occurrence_watermark"]
            or manifest["started_at"] != checkpoint["revision_watermark"]
        ):
            raise IncrementalError("pending watermark checkpoint does not match the committed batch cutoff")
        inputs = manifest["incremental"]
        if backfill_batch_id is not None and (
            backfill_batch_id != inputs["base_batch_id"] or inputs["checkpoint_version"] is not None
        ):
            raise IncrementalError("cutover is already initialized")
        self._check_deadline(deadline)
        return manifest

    def _cutover_inputs(self, batch_id: str | None) -> IncrementalInputs:
        try:
            raw = self._storage.read(_CUTOVER_KEY)
        except FileNotFoundError:
            bound = False
        else:
            bound = True
            try:
                binding = json.loads(raw)
            except (ValueError, RecursionError):
                raise IncrementalError("invalid cutover binding JSON") from None
            saved = binding.get("backfill_batch_id") if isinstance(binding, dict) else None
            if not isinstance(saved, str):
                raise IncrementalError("invalid cutover binding")
            if batch_id is not None and batch_id != saved:
                raise IncrementalError("cutover is bound to a different backfill batch")
            batch_id = saved
        if batch_id is None:
            raise IncrementalError("initial cutover requires --backfill-batch-id for a complete full-history run")
        manifest = self._runs.verify(batch_id)
        start = _time(manifest["coverage"]["start_inclusive"])
        end = _time(manifest["coverage"]["end_exclusive"])
        t0 = _time(manifest["started_at"])
        if manifest["mode"] != "backfill" or start != self._config.historical_start or end != t0:
            raise IncrementalError("cutover requires a full-history backfill with C0 equal to T0")
        scope = normalized_filter_params(historical_filters(start, end, self._config))
        params = manifest["partitions"][0]["query_params"]
        if (
            any(params.get(key) != value for key, value in scope.items())
            or {"updatedafter", "includedeleted"} & params.keys()
        ):
            raise IncrementalError("backfill filters do not match the historical configuration")
        if not bound:
            self._storage.put_once(_CUTOVER_KEY, json.dumps({"backfill_batch_id": batch_id}).encode())
        return {
            "base_batch_id": batch_id,
            "checkpoint_version": None,
            "occurrence_watermark": manifest["coverage"]["end_exclusive"],
            "revision_watermark": manifest["started_at"],
            "deletion_coverage": "inclusive",
        }

    def _new_streams(
        self,
        cutoff: datetime,
        inputs: IncrementalInputs,
    ) -> tuple[TimeWindow, dict[str, tuple[TimeWindow, FilterFactory]]]:
        occurrence = _time(inputs["occurrence_watermark"])
        revision = _time(inputs["revision_watermark"])
        if cutoff <= max(occurrence, revision):
            raise IncrementalError("run start must be later than both saved watermarks")
        start = self._config.historical_start
        requested = TimeWindow.from_datetimes(start, cutoff)
        recent = TimeWindow.from_datetimes(max(start, occurrence - self._config.occurrence_overlap), cutoff)
        streams = {
            name: (recent if name == "occurrence" else requested, factory)
            for name, factory in self._factories(inputs).items()
        }
        return requested, streams

    def _factories(self, inputs: IncrementalInputs) -> dict[str, FilterFactory]:
        updated_after = _time(inputs["revision_watermark"]) - self._config.update_overlap
        deletion = inputs["deletion_coverage"]
        filters: dict[str, FilterFactory] = {
            "occurrence": partial(historical_filters, config=self._config),
            "revision": partial(
                revision_filters,
                updated_after=updated_after,
                config=self._config,
                include_deleted="true" if deletion == "inclusive" else None,
            ),
        }
        if deletion == "separate":
            filters["deletions"] = partial(
                revision_filters,
                updated_after=updated_after,
                config=self._config,
                include_deleted="only",
            )
        return filters


def read_checkpoint(storage: Storage) -> Checkpoint | None:
    """Read and validate the shared incremental checkpoint without changing it."""
    try:
        raw = storage.read(CHECKPOINT_KEY)
    except FileNotFoundError:
        return None
    try:
        doc = json.loads(raw)
    except (ValueError, RecursionError):
        raise IncrementalError("invalid checkpoint JSON") from None
    if not isinstance(doc, dict) or not isinstance(doc.get("pending_dispatch"), bool):
        raise IncrementalError("invalid incremental checkpoint")
    batch_id = doc.get("last_batch_id")
    version = doc.get("version")
    if not isinstance(batch_id, str) or not re.fullmatch(r"[0-9a-f]{32}", batch_id):
        raise IncrementalError("invalid checkpoint batch ID")
    if doc.get("manifest_uri") != _committed_uri(batch_id) or not isinstance(version, str) or not version:
        raise IncrementalError("invalid checkpoint manifest URI or version")
    _time(doc.get("occurrence_watermark"))
    _time(doc.get("revision_watermark"))
    if "dispatch_status" in doc:
        status = doc["dispatch_status"]
        if not isinstance(status, str) or doc["pending_dispatch"] == (status == "succeeded"):
            raise IncrementalError("dispatch status conflicts with the pending checkpoint flag")
        if not doc["pending_dispatch"]:
            _check_dispatch_receipt(storage, batch_id, doc)
    return cast(Checkpoint, doc)


def _check_dispatch_receipt(storage: Storage, batch_id: str, checkpoint: Mapping[str, object]) -> None:
    try:
        receipt = json.loads(storage.read(f"{DISPATCH_COMPLETED_PREFIX}/{batch_id}.json"))
    except (FileNotFoundError, ValueError, RecursionError):
        raise IncrementalError("acknowledged dispatch is missing valid completion evidence") from None
    fields = ("manifest_uri", "dispatch_status", "dispatch_token", "job_run_id", "repair_attempts", "repair_token")
    if (
        not isinstance(receipt, dict)
        or receipt.get("batch_id") != batch_id
        or receipt.get("pending_dispatch") is not False
        or any(receipt.get(key) != checkpoint.get(key) for key in fields)
        or not receipt.get("job_run_id")
        or not receipt.get("dispatch_token")
    ):
        raise IncrementalError("dispatch completion evidence does not match its checkpoint")


def _checkpoint_inputs(checkpoint: Checkpoint) -> IncrementalInputs:
    return {
        "base_batch_id": checkpoint["last_batch_id"],
        "checkpoint_version": checkpoint["version"],
        "occurrence_watermark": checkpoint["occurrence_watermark"],
        "revision_watermark": checkpoint["revision_watermark"],
        "deletion_coverage": "inclusive",
    }


def _committed_uri(batch_id: str) -> str:
    return f"control/committed/{batch_id}.json"


def _time(value: object) -> datetime:
    if isinstance(value, str):
        try:
            return require_utc(datetime.fromisoformat(value), "checkpoint timestamp")
        except ValueError:
            pass
    raise IncrementalError("invalid UTC timestamp in checkpoint or backfill")
