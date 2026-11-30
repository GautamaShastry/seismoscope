"""Storage contract for immutable objects and versioned control documents."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Protocol


class StorageError(Exception):
    """Storage operation failed."""


class ObjectExistsError(StorageError):
    """An immutable object's key is already occupied."""


class VersionConflictError(StorageError):
    """A control document is missing, immutable, or held a different version."""


class Storage(Protocol):
    def put_once(self, key: str, data: bytes) -> None:
        """Create an immutable object from exact bytes or raise ObjectExistsError."""
        ...

    def read(self, key: str) -> bytes:
        """Read an entire object or raise FileNotFoundError."""
        ...

    def list(self, prefix: str = "") -> list[str]:
        """Return sorted object keys beginning with prefix."""
        ...

    def compare_and_set(self, key: str, expected_version: str | None, document: Mapping[str, object]) -> str:
        """Write a JSON control document with a new reserved `version` field.

        Mutable keys are control/checkpoint.json and control/runs/<batch>/progress.json.
        A None expectation requires an absent key. Otherwise the version must match.
        Return the new opaque version.
        """
        ...
