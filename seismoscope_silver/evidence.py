"""Turn audited reconciliation evidence into explicit Silver actions."""

from __future__ import annotations

import json
from collections.abc import Iterable
from datetime import datetime

from ingestion.clients.usgs import sha256_hex
from ingestion.storage.base import Storage, StorageError
from seismoscope_bronze.source import BronzeError, Observation, read_snapshot
from seismoscope_silver.catalog import Decision, SilverError


def reconciliation_decisions(
    storage: Storage, manifest_uri: str, manifest_sha256: str, observations: Iterable[Observation]
) -> tuple[Decision, ...]:
    """Use the exact report and detail files already committed and audited by Bronze."""
    try:
        snapshot = read_snapshot(storage, manifest_uri)
        body = storage.read(manifest_uri)
    except (BronzeError, FileNotFoundError, StorageError):
        raise SilverError("unable to verify audited reconciliation evidence") from None
    if (
        snapshot.audit.mode != "reconciliation"
        or snapshot.audit.manifest_sha256 != manifest_sha256
        or sha256_hex(body) != manifest_sha256
        or set(snapshot.observations) != set(observations)
    ):
        raise SilverError("reconciliation evidence differs from the Bronze audit or rows")
    report = json.loads(body)
    by_file = {row.source_file: row for row in snapshot.observations}
    decisions: list[Decision] = []
    for event in report["discrepancies"]:
        details = event["details"]
        kind = event["classification"]
        source = event["event_id"]
        features = [by_file[entry["path"]] for entry in details if entry["http_status"] == 200]
        if kind == "alias_conflict":
            decisions.extend(
                Decision(
                    "conflict", source, None, row.observed_at, row.observation_id, row.payload_sha256, manifest_uri
                )
                for row in features
            )
            continue
        if kind not in ("alias_merge", "deleted"):
            continue
        preferred = event["preferred_id"]
        detail_id = None
        for row in features:
            props = json.loads(row.raw_feature).get("properties")
            ids = props.get("ids") if isinstance(props, dict) else None
            if row.source_event_id != preferred or (
                preferred != source and (not isinstance(ids, str) or source not in ids.split(","))
            ):
                raise SilverError("reconciliation action lacks a matching exact source claim")
            if preferred is not None and preferred != source:
                decisions.append(
                    Decision(
                        "alias",
                        source,
                        preferred,
                        row.observed_at,
                        row.observation_id,
                        row.payload_sha256,
                        manifest_uri,
                    )
                )
            if (
                kind == "deleted"
                and preferred is not None
                and isinstance(props, dict)
                and props.get("status") == "deleted"
            ):
                detail_id = row.observation_id
                decisions.append(
                    Decision("deleted", preferred, None, row.observed_at, detail_id, row.payload_sha256, manifest_uri)
                )
        if kind == "deleted":
            decisions.extend(
                Decision(
                    "deleted",
                    source,
                    None,
                    datetime.fromisoformat(entry["retrieved_at"]),
                    detail_id,
                    entry["sha256"],
                    manifest_uri,
                )
                for entry in details
                if entry["http_status"] == 409 and "includedeleted" not in entry["query_params"]
            )
    return tuple(decisions)
