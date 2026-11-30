"""One-coordinator, insert-only application of a verified Bronze snapshot."""

from typing import Protocol

from seismoscope_bronze.source import BronzeError, Snapshot


class BronzeTarget(Protocol):
    def audit_exists(self, snapshot: Snapshot) -> bool:
        """Return whether a matching audit exists. Raise on conflicting or duplicate audits."""
        ...

    def observations_missing(self, snapshot: Snapshot) -> bool:
        """Return whether observations are missing. Raise on conflicting or duplicate observations."""
        ...

    def insert_observations(self, snapshot: Snapshot) -> None: ...

    def insert_audit(self, snapshot: Snapshot) -> None: ...


def apply_snapshot(target: BronzeTarget, snapshot: Snapshot) -> None:
    audited = target.audit_exists(snapshot)
    missing = target.observations_missing(snapshot)
    if audited:
        if missing:
            raise BronzeError("audited Bronze batch is missing observations")
        return
    if missing:
        target.insert_observations(snapshot)
        if target.observations_missing(snapshot):
            raise BronzeError("Bronze write did not reconcile to the committed manifest")
    target.insert_audit(snapshot)
    if not target.audit_exists(snapshot):
        raise BronzeError("Bronze write did not publish its ingestion audit")
