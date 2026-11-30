"""Atomic local storage on a filesystem with hard links and file locks."""

from __future__ import annotations

import json
import os
import re
import stat
import sys
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from pathlib import Path, PureWindowsPath
from tempfile import NamedTemporaryFile
from uuid import uuid4

from ingestion.storage.base import ObjectExistsError, StorageError, VersionConflictError

if sys.platform == "win32":
    import msvcrt
else:
    import fcntl


_SEGMENT = re.compile(r"[a-zA-Z0-9_][a-zA-Z0-9_.-]*")
_INTERNAL_DIR = ".storage-private"


def _is_control_document(key: str) -> bool:
    parts = key.casefold().split("/")
    return parts == ["control", "checkpoint.json"] or (
        len(parts) == 4 and parts[:2] == ["control", "runs"] and parts[-1] == "progress.json"
    )


class LocalStorage:
    def __init__(self, root: Path) -> None:
        self._root = root.resolve()
        self._private = self._root / _INTERNAL_DIR

    def _path(self, key: str) -> Path:
        parts = key.split("/")
        if any(
            not _SEGMENT.fullmatch(part) or part.endswith(".") or PureWindowsPath(part).is_reserved() for part in parts
        ):
            raise StorageError("invalid storage key")
        path = self._root
        for part in parts:
            path /= part
            try:
                info = path.lstat()
            except FileNotFoundError:
                break
            except OSError:
                raise StorageError(f"cannot resolve storage key: {key}") from None
            # Inspect path components without canonicalizing a just-created hard link.
            if stat.S_ISLNK(info.st_mode) or (
                getattr(info, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT
            ):
                raise StorageError("storage keys cannot use linked paths")
        return self._root.joinpath(*parts)

    @contextmanager
    def _staged(self, data: bytes) -> Iterator[Path]:
        self._private.mkdir(parents=True, exist_ok=True)
        path: Path | None = None
        try:
            # delete=False: the closed file is linked/renamed into place by the caller.
            with NamedTemporaryFile(dir=self._private, delete=False) as staged:
                path = Path(staged.name)
                staged.write(data)
                staged.flush()
                os.fsync(staged.fileno())
            yield path
        finally:
            if path is not None:
                path.unlink(missing_ok=True)

    def put_once(self, key: str, data: bytes) -> None:
        path = self._path(key)
        if _is_control_document(key):
            raise StorageError(f"control document requires compare-and-set: {key}")
        self._put_once(key, path, data)

    def _put_once(self, key: str, path: Path, data: bytes) -> None:
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            with self._staged(data) as staged:
                os.link(staged, path)
        except FileExistsError:
            raise ObjectExistsError(f"object already exists: {key}") from None
        except OSError:
            raise StorageError(f"cannot create object: {key}") from None

    def read(self, key: str) -> bytes:
        try:
            path = self._path(key)
            if _is_control_document(key):
                # Windows replacement requires ordinary reader handles to be closed.
                with self._control_lock():
                    return path.read_bytes()
            return path.read_bytes()
        except FileNotFoundError:
            raise
        except OSError:
            raise StorageError(f"cannot read object: {key}") from None

    def list(self, prefix: str = "") -> list[str]:
        if prefix:
            self._path(prefix.removesuffix("/"))
        keys = []
        for path in self._root.rglob("*"):
            relative = path.relative_to(self._root)
            if relative.parts[0] == _INTERNAL_DIR or not path.is_file():
                continue
            key = relative.as_posix()
            if key.startswith(prefix):
                try:
                    self._path(key)
                except StorageError:
                    continue  # A filesystem entry outside the key contract is not an object.
                keys.append(key)
        return sorted(keys)

    @contextmanager
    def _control_lock(self) -> Iterator[None]:
        with self._file_lock("control.lock", wait=True):
            yield

    @contextmanager
    def coordinator_lock(self) -> Iterator[None]:
        """Prevent two incremental coordinators from extracting against the same root."""
        with self._file_lock("coordinator.lock", wait=False):
            yield

    @contextmanager
    def _file_lock(self, name: str, *, wait: bool) -> Iterator[None]:
        self._private.mkdir(parents=True, exist_ok=True)
        with (self._private / name).open("a+b") as lock:
            lock.seek(0)
            try:
                if sys.platform == "win32":
                    msvcrt.locking(lock.fileno(), msvcrt.LK_LOCK if wait else msvcrt.LK_NBLCK, 1)
                else:
                    fcntl.flock(lock, fcntl.LOCK_EX if wait else fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError:
                if wait:
                    raise
                raise StorageError("cannot acquire the incremental coordinator lock") from None
            yield  # Closing the handle releases the lock, including on process exit.

    def compare_and_set(self, key: str, expected_version: str | None, document: Mapping[str, object]) -> str:
        path = self._path(key)
        if not _is_control_document(key):
            raise VersionConflictError(f"key is reserved for immutable objects: {key}")
        if "version" in document:
            raise StorageError("control document version is reserved")
        version = uuid4().hex
        try:
            encoded = json.dumps({**document, "version": version}, sort_keys=True, allow_nan=False).encode("utf-8")
        except (TypeError, ValueError):
            raise StorageError("control document is not valid JSON") from None

        try:
            with self._control_lock():
                try:
                    current = path.read_bytes()
                except FileNotFoundError:
                    if expected_version is not None:
                        raise VersionConflictError(f"missing control document: {key}") from None
                    try:
                        self._put_once(key, path, encoded)
                    except ObjectExistsError:
                        raise VersionConflictError(f"key was created concurrently: {key}") from None
                    return version

                if expected_version is None or _version(current) != expected_version:
                    raise VersionConflictError(f"control document version conflict: {key}")
                with self._staged(encoded) as staged:
                    os.replace(staged, path)
        except OSError:
            raise StorageError(f"cannot update control document: {key}") from None
        return version


def _version(raw: bytes) -> str | None:
    try:
        document = json.loads(raw)
    except (ValueError, RecursionError):
        return None
    version = document.get("version") if isinstance(document, dict) else None
    if isinstance(version, str) and re.fullmatch(r"[0-9a-f]{32}", version):
        return version
    return None
