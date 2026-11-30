"""Publish private, immutable Gold analytics to an existing Databricks catalog."""

from __future__ import annotations

import re
from collections.abc import Iterable, Sequence
from contextlib import ExitStack
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import NamedTuple, cast
from uuid import uuid4

from seismoscope_bronze.delta import SparkSession
from seismoscope_gold.analytics import GoldRelease, ReleaseMetadata, SilverEvent, build_release
from seismoscope_gold.geography import GeographyError, build_grid
from seismoscope_gold.references import load_references

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_SILVER = (
    "SELECT canonical_event_id, version_id, unix_millis(occurred_at), unix_millis(source_updated_at), "
    "unix_millis(first_observed_at), payload_sha256, latitude, longitude, magnitude, mag_type, "
    "depth_km, negative_depth "
    "FROM IDENTIFIER(:silver) WHERE is_active"
)
_EXTRA = (
    "SELECT 1 FROM (SELECT * FROM IDENTIFIER(:target) WHERE CAST(IDENTIFIER(:scope) AS STRING) BETWEEN :start AND :end "
    "EXCEPT ALL SELECT * FROM IDENTIFIER(:source)) AS difference LIMIT 1"
)
_MISSING = (
    "SELECT 1 FROM (SELECT * FROM IDENTIFIER(:source) EXCEPT ALL SELECT * FROM IDENTIFIER(:target) "
    "WHERE CAST(IDENTIFIER(:scope) AS STRING) BETWEEN :start AND :end) AS difference LIMIT 1"
)
_MERGE = "MERGE INTO IDENTIFIER(:target) AS t USING (SELECT * FROM IDENTIFIER(:source)) AS s ON "
_INSERT = " WHEN NOT MATCHED THEN INSERT *"


class _Table(NamedTuple):
    name: str
    schema: str
    scope: str
    merge: str


_DATE = _Table(
    "dim_date",
    "calendar_date DATE NOT NULL, calendar_year INT NOT NULL, calendar_month INT NOT NULL, "
    "day_of_month INT NOT NULL, iso_year INT NOT NULL, iso_week INT NOT NULL, iso_weekday INT NOT NULL",
    "calendar_date",
    _MERGE + "t.calendar_date = s.calendar_date" + _INSERT,
)
_H3 = _Table(
    "dim_h3",
    "cell_id STRING NOT NULL, grid_version STRING NOT NULL, resolution INT NOT NULL, geometry_wkt STRING NOT NULL, "
    "full_area_km2 DOUBLE NOT NULL, clipped_area_km2 DOUBLE NOT NULL, h3_version STRING NOT NULL",
    "grid_version",
    _MERGE + "t.cell_id = s.cell_id AND t.grid_version = s.grid_version" + _INSERT,
)
_COUNTY = _Table(
    "dim_county",
    "county_fips STRING NOT NULL, boundary_version STRING NOT NULL, name STRING NOT NULL, "
    "geometry_wkt STRING NOT NULL, source_vintage STRING NOT NULL, source_sha256 STRING NOT NULL, "
    "source_url STRING NOT NULL",
    "boundary_version",
    _MERGE + "t.county_fips = s.county_fips AND t.boundary_version = s.boundary_version" + _INSERT,
)
_FACT = _Table(
    "fact_earthquake",
    "release_id STRING NOT NULL, canonical_event_id STRING NOT NULL, version_id STRING NOT NULL, "
    "occurred_at TIMESTAMP_LTZ NOT NULL, calendar_date DATE NOT NULL, source_updated_at TIMESTAMP_LTZ NOT NULL, "
    "first_observed_at TIMESTAMP_LTZ NOT NULL, payload_sha256 STRING NOT NULL, latitude DOUBLE NOT NULL, "
    "longitude DOUBLE NOT NULL, magnitude DOUBLE, mag_type STRING, depth_km DOUBLE NOT NULL, "
    "negative_depth BOOLEAN NOT NULL, cell_id STRING NOT NULL, grid_version STRING NOT NULL, county_fips STRING, "
    "county_status STRING NOT NULL, boundary_version STRING NOT NULL, ocean_version STRING NOT NULL",
    "release_id",
    _MERGE + "t.release_id = s.release_id AND t.canonical_event_id = s.canonical_event_id" + _INSERT,
)
_DAILY = _Table(
    "regional_daily_activity",
    "release_id STRING NOT NULL, region_type STRING NOT NULL, region_id STRING NOT NULL, calendar_date DATE NOT NULL, "
    "event_count BIGINT NOT NULL, magnitude_count BIGINT NOT NULL, mean_magnitude DOUBLE, max_magnitude DOUBLE, "
    "mean_depth_km DOUBLE NOT NULL, negative_depth_count BIGINT NOT NULL",
    "release_id",
    _MERGE + "t.release_id = s.release_id AND t.region_type = s.region_type "
    "AND t.region_id = s.region_id AND t.calendar_date = s.calendar_date" + _INSERT,
)
_RELEASE = _Table(
    "analytics_releases",
    "release_id STRING NOT NULL, schema_version STRING NOT NULL, silver_sha256 STRING NOT NULL, "
    "grid_version STRING NOT NULL, boundary_version STRING NOT NULL, ocean_version STRING NOT NULL, "
    "ocean_source_vintage STRING NOT NULL, ocean_source_sha256 STRING NOT NULL, ocean_source_url STRING NOT NULL, "
    "resolution INT NOT NULL, date_start DATE NOT NULL, date_end DATE NOT NULL, event_count BIGINT NOT NULL, "
    "daily_activity_count BIGINT NOT NULL, eligible_cell_count BIGINT NOT NULL, county_count BIGINT NOT NULL",
    "release_id",
    _MERGE + "t.release_id = s.release_id" + _INSERT,
)


def load_gold(
    spark: SparkSession, reference_root: Path, *, catalog: str, date_end: date, resolution: int = 4
) -> ReleaseMetadata:
    """Publish one candidate release from a completed Silver catalog and two pinned archives."""
    if not re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_-]*", catalog):
        raise GeographyError("invalid Gold catalog name")
    try:
        geography = load_references(reference_root)
        grid = build_grid(resolution)
        prefix = f"`{catalog}`"
        rows = spark.sql(_SILVER, args={"silver": f"{prefix}.silver.earthquakes"}).collect()
        release = build_release(
            (_event(cast(Sequence[object], row)) for row in rows), geography, grid, date_end=date_end
        )
        _write(spark, prefix, release)
    except GeographyError:
        raise
    except Exception:
        raise GeographyError("Gold Delta operation failed") from None
    return release.metadata


def _event(row: Sequence[object]) -> SilverEvent:
    key, version, occurred, updated, observed, digest, lat, lon, mag, mag_type, depth, negative = row
    return SilverEvent(
        cast(str, key),
        cast(str, version),
        _timestamp(occurred),
        _timestamp(updated),
        _timestamp(observed),
        cast(str, digest),
        cast(float, lat),
        cast(float, lon),
        cast(float | None, mag),
        cast(str | None, mag_type),
        cast(float, depth),
        cast(bool, negative),
    )


def _timestamp(value: object) -> datetime:
    if type(value) is not int:
        raise GeographyError("active Silver event has a missing or invalid timestamp")
    return _EPOCH + timedelta(milliseconds=value)


def _write(spark: SparkSession, prefix: str, release: GoldRelease) -> None:
    md = release.metadata
    with ExitStack() as cleanup:
        date_table = _stage(
            spark, cleanup, prefix, _DATE, release.dates, md.date_start.isoformat(), md.date_end.isoformat()
        )
        grid = _stage(spark, cleanup, prefix, _H3, release.cells, md.grid_version, md.grid_version)
        county = _stage(spark, cleanup, prefix, _COUNTY, release.counties, md.boundary_version, md.boundary_version)
        facts = _stage(spark, cleanup, prefix, _FACT, release.facts, md.release_id, md.release_id)
        daily = _stage(spark, cleanup, prefix, _DAILY, release.activity, md.release_id, md.release_id)
        completion = _stage(spark, cleanup, prefix, _RELEASE, (md,), md.release_id, md.release_id)
        pending = [(table, args) for table, args in (date_table, grid, county, facts, daily) if _missing(spark, args)]
        if not _missing(spark, completion[1]):
            if pending:
                raise GeographyError("published Gold release is missing rows")
            return
        for table, args in (*pending, completion):
            spark.sql(table.merge, args=args).collect()
            if _missing(spark, args):
                raise GeographyError("Gold merge did not reconcile to its release")


def _stage(
    spark: SparkSession,
    cleanup: ExitStack,
    prefix: str,
    table: _Table,
    rows: Iterable[tuple[object, ...]],
    start: str,
    end: str,
) -> tuple[_Table, dict[str, str]]:
    target = f"{prefix}.gold.{table.name}"
    spark.sql(
        f"CREATE TABLE IF NOT EXISTS IDENTIFIER(:target) ({table.schema}) USING DELTA", args={"target": target}
    ).collect()
    name = f"_gold_{uuid4().hex}"
    cleanup.callback(spark.catalog.dropTempView, name)
    spark.createDataFrame([tuple(row) for row in rows], table.schema).createOrReplaceTempView(name)
    return table, {"target": target, "source": name, "scope": table.scope, "start": start, "end": end}


def _missing(spark: SparkSession, args: dict[str, str]) -> bool:
    if spark.sql(_EXTRA, args=args).collect():
        raise GeographyError("conflicting or duplicate rows in immutable Gold scope")
    return bool(spark.sql(_MISSING, args=args).collect())
