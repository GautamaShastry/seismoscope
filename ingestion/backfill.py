"""Historical USGS extraction with frozen scope and resumable local manifests."""

from __future__ import annotations

from datetime import datetime
from functools import partial

from ingestion.config import ConfigError, IngestionConfig, historical_filters, require_utc
from ingestion.manifests import CommittedManifest, ManifestStore
from ingestion.partitioning import EventClient, Partitioner, TimeWindow


def start_backfill(
    runs: ManifestStore,
    config: IngestionConfig,
    *,
    started_at: datetime,
    start: datetime | None,
    end: datetime | None,
    code_version: str,
) -> str:
    """Create a historical batch before extraction. Omitted end freezes the cutoff at T0."""
    run_start = require_utc(started_at.replace(microsecond=started_at.microsecond // 1000 * 1000), "run start")
    start = config.historical_start if start is None else require_utc(start, "start")
    end = run_start if end is None else require_utc(end, "end")
    if start < config.historical_start:
        raise ConfigError("start precedes the configured historical catalog start")
    if end > run_start:
        raise ConfigError("end must be at or before the run start")
    window = TimeWindow.from_datetimes(start, end)
    return runs.start(
        "backfill",
        window,
        partial(historical_filters, config=config),
        code_version=code_version,
        started_at=run_start,
    )


def extract_backfill(
    runs: ManifestStore,
    client: EventClient,
    config: IngestionConfig,
    batch_id: str,
    *,
    deadline: float,
) -> CommittedManifest:
    """Extract or resume the saved batch using the configured historical filters."""
    partitioner = Partitioner(
        client,
        split_threshold=config.split_threshold,
        api_limit=config.api_limit,
    )
    return runs.extract(
        batch_id,
        partitioner,
        partial(historical_filters, config=config),
        deadline=deadline,
        expected_mode="backfill",
    )
