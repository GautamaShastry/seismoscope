"""Recover and dispatch committed incremental batches through a local outbox."""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Callable, Mapping
from dataclasses import asdict, dataclass, replace
from typing import Literal, Protocol, cast

from ingestion.incremental import CHECKPOINT_KEY, DISPATCH_COMPLETED_PREFIX, CoordinatedStorage, read_checkpoint
from ingestion.manifests import ManifestStore
from ingestion.storage.base import ObjectExistsError, Storage

_MOCK_JOBS = "control/dispatch/mock"
_BATCH_ID = re.compile(r"[0-9a-f]{32}")
_LOCAL_JOB = re.compile(r"local-[0-9a-f]{64}")

JobStatus = Literal["queued", "running", "succeeded", "failed"]
DispatchStatus = Literal[
    "unsubmitted",
    "submitting",
    "submission_unknown",
    "rejected",
    "queued",
    "running",
    "poll_unknown",
    "failed",
    "repairing",
    "repair_unknown",
    "succeeded",
]
_JOB_STATUSES = {"queued", "running", "succeeded", "failed"}
_NO_JOB = {"unsubmitted", "submitting", "submission_unknown", "rejected"}
_REPAIRING = {"repairing", "repair_unknown"}


class DispatchError(Exception):
    """The current dispatch could not safely proceed."""


class DispatchUnknownError(DispatchError):
    """An operation may have happened, but its outcome is unknown."""


class DispatchRejectedError(DispatchError):
    """The adapter confirmed the submission or repair request was rejected."""


@dataclass(frozen=True)
class JobSnapshot:
    job_run_id: str
    status: JobStatus


class Dispatcher(Protocol):
    """The adapter must reuse the same logical job or repair when a token is replayed."""

    def submit(self, batch_id: str, manifest_uri: str, token: str) -> JobSnapshot: ...

    def poll(self, job_run_id: str) -> JobSnapshot: ...

    def repair(self, job_run_id: str, token: str) -> JobSnapshot: ...


@dataclass(frozen=True)
class DispatchState:
    batch_id: str
    manifest_uri: str
    pending_dispatch: bool
    dispatch_status: DispatchStatus = "unsubmitted"
    dispatch_token: str | None = None
    job_run_id: str | None = None
    repair_attempts: int = 0
    repair_token: str | None = None


def dispatch_token(batch_id: str) -> str:
    """Return the stable, 64-character initial submission token for the batch."""
    return hashlib.sha256(f"seismoscope:dispatch:{_batch_id(batch_id)}".encode()).hexdigest()


def _repair_token(batch_id: str, attempt: int) -> str:
    return hashlib.sha256(f"seismoscope:repair:{batch_id}:{attempt}".encode()).hexdigest()


class DispatchCoordinator:
    def __init__(self, storage: CoordinatedStorage, dispatcher: Dispatcher) -> None:
        self._storage = storage
        self._dispatcher = dispatcher
        self._manifests = ManifestStore(storage)

    def run(self, *, batch_id: str | None = None, repair: bool = False) -> DispatchState:
        """Recover the current outbox or return a completed receipt for an explicitly selected batch."""
        if batch_id is not None:
            _batch_id(batch_id)
        with self._storage.coordinator_lock():
            checkpoint = read_checkpoint(self._storage)
            if checkpoint is None or (batch_id is not None and batch_id != checkpoint["last_batch_id"]):
                if repair or batch_id is None:
                    raise DispatchError("no current checkpoint is available for dispatch or repair")
                return self._receipt(batch_id)

            active = checkpoint["last_batch_id"]
            manifest = self._manifests.verify(active)
            if (
                manifest["mode"] != "incremental"
                or manifest["started_at"] != checkpoint["occurrence_watermark"]
                or manifest["started_at"] != checkpoint["revision_watermark"]
            ):
                raise DispatchError("dispatch checkpoint does not match its committed incremental manifest")
            state = _read_state(checkpoint, active)
            version = checkpoint["version"]
            original = {key: value for key, value in checkpoint.items() if key != "version"}

            def persist(updated: DispatchState) -> DispatchState:
                nonlocal version
                fields = asdict(updated)
                fields.pop("batch_id")
                version = self._storage.compare_and_set(CHECKPOINT_KEY, version, {**original, **fields})
                return updated

            try:
                completed = self._receipt(active)
            except FileNotFoundError:
                if not state.pending_dispatch:
                    raise DispatchError("the completed checkpoint is missing its dispatch receipt") from None
            else:
                if repair:
                    raise DispatchError("completed jobs cannot be repaired")
                if (
                    completed.dispatch_token != state.dispatch_token
                    or (state.job_run_id is not None and completed.job_run_id != state.job_run_id)
                    or completed.repair_attempts != state.repair_attempts
                    or completed.repair_token != state.repair_token
                ):
                    raise DispatchError("completion receipt does not match the dispatch checkpoint")
                return persist(completed) if state.pending_dispatch else completed
            return self._recover(state, persist, repair)

    def _recover(
        self,
        state: DispatchState,
        persist: Callable[[DispatchState], DispatchState],
        repair: bool,
    ) -> DispatchState:
        if state.dispatch_status in _REPAIRING:
            return self._repair(state, persist)
        if state.dispatch_status in {"failed", "rejected"}:
            if not repair:
                return state
            attempts = state.repair_attempts + 1
            if state.job_run_id is None:
                # The adapter confirmed no job was accepted. Retry with the original token.
                updated = persist(replace(state, dispatch_status="submitting", repair_attempts=attempts))
                return self._submit(updated, persist)
            updated = persist(
                replace(
                    state,
                    dispatch_status="repairing",
                    repair_attempts=attempts,
                    repair_token=_repair_token(state.batch_id, attempts),
                )
            )
            return self._repair(updated, persist)
        if repair:
            raise DispatchError("repair requires a confirmed failed job or rejected submission")
        if state.job_run_id is not None:
            try:
                snapshot = self._dispatcher.poll(state.job_run_id)
            except (DispatchUnknownError, DispatchRejectedError):
                return persist(replace(state, dispatch_status="poll_unknown"))
            return self._apply_snapshot(state, snapshot, persist)
        if state.dispatch_token is None:
            state = persist(replace(state, dispatch_status="submitting", dispatch_token=dispatch_token(state.batch_id)))
        return self._submit(state, persist)

    def _submit(self, state: DispatchState, persist: Callable[[DispatchState], DispatchState]) -> DispatchState:
        if state.dispatch_token is None:
            raise DispatchError("submission has no saved idempotency token")
        try:
            snapshot = self._dispatcher.submit(state.batch_id, state.manifest_uri, state.dispatch_token)
        except DispatchUnknownError:
            return persist(replace(state, dispatch_status="submission_unknown"))
        except DispatchRejectedError:
            return persist(replace(state, dispatch_status="rejected"))
        return self._apply_snapshot(state, snapshot, persist)

    def _repair(self, state: DispatchState, persist: Callable[[DispatchState], DispatchState]) -> DispatchState:
        if state.job_run_id is None or state.repair_token is None:
            raise DispatchError("repair has no saved job ID or idempotency token")
        try:
            snapshot = self._dispatcher.repair(state.job_run_id, state.repair_token)
        except DispatchUnknownError:
            return persist(replace(state, dispatch_status="repair_unknown"))
        except DispatchRejectedError:
            return persist(replace(state, dispatch_status="failed"))
        return self._apply_snapshot(state, snapshot, persist)

    def _apply_snapshot(
        self,
        state: DispatchState,
        snapshot: JobSnapshot,
        persist: Callable[[DispatchState], DispatchState],
    ) -> DispatchState:
        if not isinstance(snapshot.job_run_id, str) or not snapshot.job_run_id.strip():
            raise DispatchError("adapter returned an invalid job ID")
        if snapshot.status not in _JOB_STATUSES or state.job_run_id not in (None, snapshot.job_run_id):
            raise DispatchError("adapter returned an invalid status or a different job ID")
        updated = replace(
            state,
            job_run_id=snapshot.job_run_id,
            dispatch_status=snapshot.status,
            pending_dispatch=snapshot.status != "succeeded",
        )
        if not updated.pending_dispatch:
            try:
                self._storage.put_once(_receipt_key(updated.batch_id), _json_bytes(asdict(updated)))
            except ObjectExistsError:
                if self._receipt(updated.batch_id) != updated:
                    raise DispatchError("conflicting dispatch completion receipt") from None
        return persist(updated)

    def _receipt(self, batch_id: str) -> DispatchState:
        doc = _object(self._storage.read(_receipt_key(batch_id)))
        if doc.get("batch_id") != batch_id:
            raise DispatchError("completion receipt has the wrong batch ID")
        state = _read_state(doc, batch_id)
        if state.dispatch_status != "succeeded" or state.pending_dispatch:
            raise DispatchError("completion receipt must record a successful job")
        return state


class LocalDispatcher:
    """Durable mock that records one immediately successful job per submission token."""

    def __init__(self, storage: Storage) -> None:
        self._storage = storage

    def submit(self, batch_id: str, manifest_uri: str, token: str) -> JobSnapshot:
        if token != dispatch_token(batch_id) or manifest_uri != _manifest_uri(batch_id):
            raise DispatchRejectedError("mock submission identity does not match its batch")
        job_id = f"local-{token}"
        record = {"batch_id": batch_id, "manifest_uri": manifest_uri, "job_run_id": job_id, "status": "succeeded"}
        key = _local_job_key(job_id)
        try:
            self._storage.put_once(key, _json_bytes(record))
        except ObjectExistsError:
            if _object(self._storage.read(key)) != record:
                raise DispatchError("conflicting local mock job record") from None
        return JobSnapshot(job_id, "succeeded")

    def poll(self, job_run_id: str) -> JobSnapshot:
        try:
            record = _object(self._storage.read(_local_job_key(job_run_id)))
        except FileNotFoundError:
            raise DispatchUnknownError("mock job record is unavailable") from None
        if record.get("job_run_id") != job_run_id or record.get("status") != "succeeded":
            raise DispatchError("invalid local mock job record")
        return JobSnapshot(job_run_id, "succeeded")

    def repair(self, job_run_id: str, token: str) -> JobSnapshot:
        raise DispatchRejectedError("the immediately successful local mock has no failed jobs to repair")


def _read_state(doc: Mapping[str, object], batch_id: str) -> DispatchState:
    pending = doc.get("pending_dispatch")
    raw_status = doc.get("dispatch_status", "unsubmitted")
    if (
        doc.get("manifest_uri") != _manifest_uri(batch_id)
        or not isinstance(pending, bool)
        or not isinstance(raw_status, str)
        or raw_status not in (_JOB_STATUSES | _NO_JOB | _REPAIRING | {"poll_unknown"})
    ):
        raise DispatchError("invalid pending dispatch state")
    status = cast(DispatchStatus, raw_status)
    token = _optional_text(doc, "dispatch_token")
    job = _optional_text(doc, "job_run_id")
    repair = _optional_text(doc, "repair_token")
    attempts = doc.get("repair_attempts", 0)
    if type(attempts) is not int or attempts < 0 or pending == (status == "succeeded"):
        raise DispatchError("invalid repair attempts or terminal checkpoint status")
    if (status == "unsubmitted") != (token is None) or (token is not None and token != dispatch_token(batch_id)):
        raise DispatchError("invalid saved submission token")
    if (job is None) != (status in _NO_JOB):
        raise DispatchError("saved job ID does not match dispatch state")
    if status in _REPAIRING and repair is None:
        raise DispatchError("repair state requires a saved repair token")
    if repair is not None and (job is None or attempts < 1 or repair != _repair_token(batch_id, attempts)):
        raise DispatchError("invalid saved repair token")
    return DispatchState(batch_id, _manifest_uri(batch_id), pending, status, token, job, attempts, repair)


def _optional_text(doc: Mapping[str, object], key: str) -> str | None:
    value = doc.get(key)
    if value is not None and (not isinstance(value, str) or not value.strip()):
        raise DispatchError(f"invalid dispatch field {key}")
    return value


def _batch_id(value: str) -> str:
    if not _BATCH_ID.fullmatch(value):
        raise DispatchError("invalid dispatch batch ID")
    return value


def _manifest_uri(batch_id: str) -> str:
    return f"control/committed/{_batch_id(batch_id)}.json"


def _receipt_key(batch_id: str) -> str:
    return f"{DISPATCH_COMPLETED_PREFIX}/{_batch_id(batch_id)}.json"


def _local_job_key(job_run_id: str) -> str:
    if not _LOCAL_JOB.fullmatch(job_run_id):
        raise DispatchError("invalid local mock job ID")
    return f"{_MOCK_JOBS}/{job_run_id}.json"


def _object(raw: bytes) -> dict[str, object]:
    try:
        value = json.loads(raw)
    except (ValueError, RecursionError):
        raise DispatchError("invalid dispatch record JSON") from None
    if not isinstance(value, dict):
        raise DispatchError("invalid dispatch record")
    return value


def _json_bytes(data: Mapping[str, object]) -> bytes:
    return json.dumps(dict(data), sort_keys=True, allow_nan=False).encode("utf-8")
