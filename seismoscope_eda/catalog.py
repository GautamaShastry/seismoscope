"""Project verified development observations with bounded in-memory batches."""

from __future__ import annotations

import gzip
import json
from collections.abc import Iterable, Iterator
from contextlib import ExitStack
from datetime import datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import IO, Literal

from ingestion.clients.usgs import sha256_hex
from ingestion.manifests import ManifestStore
from ingestion.partitioning import TimeWindow
from ingestion.storage.base import Storage
from seismoscope_bronze.source import Observation, iter_partition_observations
from seismoscope_eda.profile import ManifestInput, check_observation_bounds
from seismoscope_eda.windows import EdaError
from seismoscope_silver.catalog import Projection, project_silver

_SHARDS = 64


def _timestamp(value: object) -> str:
    if not isinstance(value, datetime):
        raise TypeError("expected an observation timestamp")
    return value.isoformat()


def _open_shard(path: Path, mode: Literal["rt", "wt"]) -> IO[str]:
    if path.suffix == ".gz":
        return gzip.open(path, mode, compresslevel=1, encoding="utf-8", newline="\n")
    return path.open(mode, encoding="utf-8", newline="\n")


def _read_shard(path: Path) -> Iterator[Observation]:
    with _open_shard(path, "rt") as source:
        for line in source:
            fields = json.loads(line)
            updated = datetime.fromisoformat(fields[7]) if fields[7] is not None else None
            yield Observation(
                fields[0],
                fields[1],
                fields[2],
                fields[3],
                fields[4],
                fields[5],
                fields[6],
                updated,
                datetime.fromisoformat(fields[8]),
                fields[9],
                fields[10],
            )


def project_development(
    storage: Storage, inputs: Iterable[ManifestInput], work_dir: Path, *, compress_scratch: bool = False
) -> Iterator[Projection]:
    """Reuse Silver within stable source-ID shards. Occurrence backfills have no alias decisions."""
    store = ManifestStore(storage)
    with TemporaryDirectory(dir=work_dir, prefix="eda-") as temporary:
        suffix = ".jsonl.gz" if compress_scratch else ".jsonl"
        paths = [Path(temporary) / f"{index:02d}{suffix}" for index in range(_SHARDS)]
        with ExitStack() as stack:
            writers = [stack.enter_context(_open_shard(path, "wt")) for path in paths]
            for item in inputs:
                raw = storage.read(item.uri)
                if sha256_hex(raw) != item.sha256:
                    raise EdaError("committed manifest differs from its expected digest")
                manifest = store.parse_metadata(item.batch_id, raw)
                seen = 0
                for part in manifest["partitions"]:
                    coverage = part["coverage"]
                    bounds = TimeWindow.from_datetimes(
                        datetime.fromisoformat(coverage["start_inclusive"]),
                        datetime.fromisoformat(coverage["end_exclusive"]),
                    )
                    for row in iter_partition_observations(store, item.batch_id, part):
                        check_observation_bounds(row, bounds)
                        identity = row.source_event_id or row.observation_id
                        shard = int(sha256_hex(identity.encode())[:2], 16) % _SHARDS
                        writers[shard].write(json.dumps(row, default=_timestamp, separators=(",", ":")) + "\n")
                        seen += 1
                if seen != item.raw_records:
                    raise EdaError("verified Bronze row count differs from committed scope")
        for path in paths:
            yield project_silver(_read_shard(path))
