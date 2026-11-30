# Gold geography and historical analytics

Gold reads the active Silver earthquake catalog and materializes one immutable release per choice of source rows, reference versions, calendar, and candidate H3 resolution. Use one coordinator and start Gold after the Silver run finishes successfully.

## Reference inputs

Keep the two original ZIP archives in the same private reference directory. The loader checks their SHA-256 digests before opening them. On Free Edition, upload the archives to a Unity Catalog volume with the original filenames. The versions, URLs, and content hashes are pinned in `seismoscope_gold/references.py`.

| Archive | Use |
|---|---|
| `tl_2024_us_county.zip` | U.S. Census Bureau 2024 TIGER/Line Counties. The national source archive is about 84 MB. The loader selects all 58 California FIPS and transforms NAD83 geometry to WGS84. [Archive](https://www2.census.gov/geo/tiger/TIGER2024/COUNTY/tl_2024_us_county.zip) · [TIGER/Line documentation](https://www.census.gov/geographies/mapping-files/time-series/geo/tiger-line-file.2024.html) |
| `ne_10m_ocean.zip` | Natural Earth 1:10m ocean, version 5.1.1. The loader uses this generalized shoreline to identify offshore points independently of TIGER county jurisdictions. [Archive](https://naturalearth.s3.amazonaws.com/10m_physical/ne_10m_ocean.zip) · [Natural Earth ocean documentation](https://www.naturalearthdata.com/downloads/10m-physical-vectors/) |

View the shoreline classification as an analytical mask at the reference scale. Ocean interior takes precedence over county water, inland waters use the county polygons, and ties on a shared county boundary pick the lowest FIPS. A point outside the ocean mask with no covering California county is classified `outside_california`. The study rectangle includes all four edges and is separate from statewide county membership.

The H3 grid covers the full study rectangle, including cells without events. Classification uses H3 point indexing. Its dimension geometry clips each cell's longitude-latitude display polygon to the rectangle, and area is measured on the WGS84 ellipsoid. Resolution 4 is the initial candidate. Runs at 3 and 5 can produce separate releases for EDA. [H3 region functions](https://h3geo.org/docs/api/regions/)

## Run one candidate release

Check the target notebook with `platform.python_version()` and `platform.machine()` before preparing wheels. The geospatial extra includes compiled packages, so their wheels must match the notebook's Python version, OS, and CPU. On a matching build host, run `python -m pip wheel ".[geo]" --wheel-dir PATH_TO_WHEELHOUSE`. From a different platform, build the project wheel with `--no-deps` and download the dependencies with `pip download --only-binary=:all:` and the target platform and Python flags. The Free Edition smoke workspace reported Linux ARM64 and Python 3.11.10.

Install the uploaded wheel from the private volume using the [Bronze runbook](../bronze/README.md) with `seismoscope[geo]==0.1.0`. The notebook reads the private Silver table and reference volume and creates, reads, and modifies tables in the prepared `gold` schema.

```python
from datetime import date
from pathlib import Path

from seismoscope_gold.delta import load_gold

metadata = load_gold(
    spark,
    Path("/Volumes/catalog/schema/files/reference"),
    catalog="catalog",
    date_end=date(2024, 12, 31),
    resolution=4,
)
```

Use the UTC date extent for the intended release. Every active Silver occurrence must fall between January 1, 2000 and the inclusive `date_end`. Calendar extent and eligible grid membership describe where rows can be indexed. Coverage and sample sufficiency come from ingestion and EDA evidence.

## Tables and reconciliation

| Table | Grain |
|---|---|
| `gold.dim_date` | `calendar_date` |
| `gold.dim_county` | `county_fips, boundary_version` |
| `gold.dim_h3` | `cell_id, grid_version` |
| `gold.fact_earthquake` | `release_id, canonical_event_id` |
| `gold.regional_daily_activity` | `release_id, region_type, region_id, calendar_date` |
| `gold.analytics_releases` | `release_id` |

Read releases listed in `analytics_releases`. The loader inserts the marker after all five data tables reconcile, and replay finishes a recoverable write using the same release ID. The marker stores the input digest, version keys, calendar, resolution, and row counts. Gold collects the active Silver data in driver memory. Use bounded inputs in Free Edition.

Choose one `region_type` for any total. The `h3` family counts each active earthquake once in its cell. The `county` family counts each active earthquake once in a FIPS bucket or the explicit `offshore` and `outside_california` buckets. Each family reconciles to `fact_earthquake`. County boundary joins use real FIPS and the release's boundary version.

Daily activity is sparse. For zero-event windows, start from the selected release's eligible H3 cells and valid calendar dates, then left join the H3 activity family. Treat a missing activity row as zero only for dates with independently established coverage. Missing magnitudes remain null and contribute to event counts, while magnitude statistics use only rows with a magnitude.
