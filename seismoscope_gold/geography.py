"""Independent H3 cell and California county assignment for the study rectangle."""

from __future__ import annotations

import json
import math
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from importlib import import_module
from types import MappingProxyType
from typing import Literal, NamedTuple, Protocol, cast

from pyproj import Geod
from shapely import STRtree
from shapely.geometry import Point, Polygon, box
from shapely.geometry.base import BaseGeometry
from shapely.geometry.polygon import orient

from ingestion.clients.usgs import sha256_hex
from ingestion.config import StudyArea

_AREA = StudyArea()
_BOUNDS = (_AREA.min_longitude, _AREA.min_latitude, _AREA.max_longitude, _AREA.max_latitude)
_STUDY = box(*_BOUNDS)
_GEOD = Geod(ellps="WGS84")
CANDIDATE_RESOLUTIONS = (3, 4, 5)
CountyStatus = Literal["county", "offshore", "outside_california"]


class GeographyError(Exception):
    """A geography input or analytics release failed validation."""


class _H3(Protocol):
    __version__: str

    def LatLngPoly(self, outer: Sequence[tuple[float, float]], /) -> object: ...
    def h3shape_to_cells_experimental(self, shape: object, resolution: int, /, *, contain: str) -> list[str]: ...
    def cell_to_boundary(self, cell_id: str, /) -> Sequence[tuple[float, float]]: ...
    def latlng_to_cell(self, lat: float, lon: float, resolution: int, /) -> str: ...
    def is_valid_cell(self, cell_id: str, /) -> bool: ...


_H3_API = cast(_H3, import_module("h3"))


class BoundarySource(NamedTuple):
    vintage: str
    sha256: str
    url: str


class County(NamedTuple):
    fips: str
    name: str
    geometry: BaseGeometry


class CountyDimension(NamedTuple):
    county_fips: str
    boundary_version: str
    name: str
    geometry_wkt: str
    source_vintage: str
    source_sha256: str
    source_url: str


class H3Cell(NamedTuple):
    cell_id: str
    grid_version: str
    resolution: int
    geometry_wkt: str
    full_area_km2: float
    clipped_area_km2: float
    h3_version: str


class Geography:
    def __init__(
        self,
        counties: Sequence[County],
        ocean: BaseGeometry,
        county_source: BoundarySource,
        ocean_source: BoundarySource,
    ) -> None:
        self.counties = tuple(sorted(counties, key=lambda county: county.fips))
        if not self.counties or len({county.fips for county in self.counties}) != len(self.counties):
            raise GeographyError("missing or duplicate county FIPS")
        if any(
            not re.fullmatch(r"06[0-9]{3}", county.fips)
            or not county.name
            or county.geometry.is_empty
            or not county.geometry.is_valid
            or county.geometry.geom_type not in ("Polygon", "MultiPolygon")
            for county in self.counties
        ):
            raise GeographyError("invalid California county reference")
        if ocean.is_empty or not ocean.is_valid or ocean.geom_type not in ("Polygon", "MultiPolygon"):
            raise GeographyError("invalid study-area ocean mask")
        self.county_source = county_source
        self.ocean_source = ocean_source
        self._ocean = ocean
        self._index = STRtree([county.geometry for county in self.counties])
        self.boundary_version = "county-" + fingerprint(
            (county_source, [(c.fips, c.name, c.geometry.wkt) for c in self.counties])
        )
        self.ocean_version = "ocean-" + fingerprint((ocean_source, ocean.wkt))

    def classify(self, lon: float, lat: float) -> tuple[CountyStatus, str | None]:
        """Assign one county or explicit unassigned category, independently of H3."""
        point = _point(lon, lat)
        if self._ocean.contains(point):
            return "offshore", None
        matches = self._index.query(point, predicate="covered_by")
        if len(matches):
            return "county", self.counties[min(int(index) for index in matches)].fips
        return "outside_california", None

    def dimensions(self) -> tuple[CountyDimension, ...]:
        return tuple(
            CountyDimension(county.fips, self.boundary_version, county.name, county.geometry.wkt, *self.county_source)
            for county in self.counties
        )


@dataclass(frozen=True)
class Grid:
    resolution: int
    version: str
    cells: Mapping[str, H3Cell]

    def assign(self, lon: float, lat: float) -> str:
        _point(lon, lat)
        cell = _H3_API.latlng_to_cell(lat, lon, self.resolution)
        if cell not in self.cells:
            raise GeographyError("study point is missing from the eligible H3 grid")
        return cell


def build_grid(resolution: int = 4) -> Grid:
    if type(resolution) is not int or resolution not in CANDIDATE_RESOLUTIONS:
        raise GeographyError("H3 resolution must be a candidate from 3 through 5")
    west, south, east, north = _BOUNDS
    # The candidate envelope has margin because H3's spherical edges and WGS84
    # lon/lat display segments differ along the rectangle perimeter.
    margin = 1.0
    shape = _H3_API.LatLngPoly(
        (
            (south - margin, west - margin),
            (south - margin, east + margin),
            (north + margin, east + margin),
            (north + margin, west - margin),
        )
    )
    candidates = _H3_API.h3shape_to_cells_experimental(shape, resolution, contain="bbox_overlap")
    clipped_cells = []
    for cell in sorted(set(candidates)):
        polygon = Polygon([(lon, lat) for lat, lon in _H3_API.cell_to_boundary(cell)])
        clipped = _STUDY.intersection(polygon)
        if clipped.is_empty or clipped.area <= 0:
            continue
        if not isinstance(clipped, Polygon) or not _H3_API.is_valid_cell(cell):
            raise GeographyError("invalid clipped H3 cell")
        clipped_cells.append((cell, clipped.wkt, _area_km2(polygon), _area_km2(clipped)))
    if not clipped_cells:
        raise GeographyError("empty candidate H3 grid")
    version = "h3-" + fingerprint((_H3_API.__version__, resolution, _BOUNDS, clipped_cells))
    cells = {
        cell: H3Cell(cell, version, resolution, wkt, full, clipped, _H3_API.__version__)
        for cell, wkt, full, clipped in clipped_cells
    }
    return Grid(resolution, version, MappingProxyType(cells))


def _area_km2(polygon: Polygon) -> float:
    area, _ = _GEOD.geometry_area_perimeter(orient(polygon))
    return abs(area) / 1_000_000


def _point(lon: float, lat: float) -> Point:
    west, south, east, north = _BOUNDS
    if not (math.isfinite(lon) and math.isfinite(lat) and west <= lon <= east and south <= lat <= north):
        raise GeographyError("active Silver event lies outside the study rectangle")
    return Point(lon, lat)


def fingerprint(value: object) -> str:
    return sha256_hex(json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode())
