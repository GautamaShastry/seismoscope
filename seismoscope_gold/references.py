"""Load only the pinned government county and Natural Earth ocean archives."""

from __future__ import annotations

from collections.abc import Iterable
from contextlib import closing
from hashlib import file_digest
from importlib import import_module
from io import BytesIO
from pathlib import Path
from typing import Protocol, cast
from zipfile import BadZipFile, ZipFile

from pyproj import Transformer
from shapely import make_valid, union_all
from shapely.errors import GEOSException
from shapely.geometry import GeometryCollection, shape
from shapely.geometry.base import BaseGeometry
from shapely.ops import transform

from seismoscope_gold.geography import _STUDY, BoundarySource, County, Geography, GeographyError

COUNTY_FILE = "tl_2024_us_county.zip"
OCEAN_FILE = "ne_10m_ocean.zip"
COUNTY_SOURCE = BoundarySource(
    "2024 TIGER/Line Counties",
    "04e668d3502757c837c13444730547cd967f28a2c49aeffb873d1792ab2cb97b",
    "https://www2.census.gov/geo/tiger/TIGER2024/COUNTY/tl_2024_us_county.zip",
)
OCEAN_SOURCE = BoundarySource(
    "Natural Earth 1:10m ocean 5.1.1",
    "db626fcd5d50b096b156c78a2cc95011b39f32a61b4e47d147e3f7a77b8b2719",
    "https://naturalearth.s3.amazonaws.com/10m_physical/ne_10m_ocean.zip",
)


class _Shape(Protocol):
    @property
    def __geo_interface__(self) -> dict[str, object]: ...


class _Record(Protocol):
    oid: int

    def __getitem__(self, index: int, /) -> object: ...


class _Reader(Protocol):
    def iterRecords(self, *, fields: list[str]) -> Iterable[_Record]: ...
    def shape(self, index: int, /) -> _Shape: ...
    def iterShapes(self) -> Iterable[_Shape]: ...
    def close(self) -> None: ...


class _PyShp(Protocol):
    def Reader(self, *, shp: BytesIO, shx: BytesIO, dbf: BytesIO) -> _Reader: ...


_SHAPEFILE = cast(_PyShp, import_module("shapefile"))


def load_references(root: Path) -> Geography:
    """Verify exact local archives, then read the 58 CA counties and the study ocean mask."""
    try:
        counties = _counties(root / COUNTY_FILE)
        ocean = _ocean(root / OCEAN_FILE)
    except (OSError, BadZipFile, KeyError, ValueError, GEOSException):
        raise GeographyError("unable to read pinned boundary archive") from None
    return Geography(counties, ocean, COUNTY_SOURCE, OCEAN_SOURCE)


def _reader(path: Path, source: BoundarySource) -> _Reader:
    with path.open("rb") as stream:
        if file_digest(stream, "sha256").hexdigest() != source.sha256:
            raise GeographyError(f"boundary archive hash mismatch for {path.name}")
        stream.seek(0)
        with ZipFile(stream) as archive:
            return _SHAPEFILE.Reader(
                shp=BytesIO(archive.read(f"{path.stem}.shp")),
                shx=BytesIO(archive.read(f"{path.stem}.shx")),
                dbf=BytesIO(archive.read(f"{path.stem}.dbf")),
            )


def _counties(path: Path) -> tuple[County, ...]:
    convert = Transformer.from_crs("EPSG:4269", "EPSG:4326", always_xy=True, allow_ballpark=False)
    counties = []
    with closing(_reader(path, COUNTY_SOURCE)) as reader:
        for row in reader.iterRecords(fields=["STATEFP", "GEOID", "NAME"]):
            if row[0] == "06":
                geom = transform(convert.transform, shape(reader.shape(row.oid)))
                counties.append(County(str(row[1]), str(row[2]), _polygons(make_valid(geom)).normalize()))
    if {row.fips for row in counties} != {f"06{index:03d}" for index in range(1, 116, 2)}:
        raise GeographyError("TIGER/Line reference does not contain all California county FIPS")
    return tuple(counties)


def _ocean(path: Path) -> BaseGeometry:
    # Extend beyond the inclusive study boundary so an ocean point at the study
    # edge remains in the interior of the ocean mask.
    envelope = _STUDY.buffer(1.0)
    with closing(_reader(path, OCEAN_SOURCE)) as reader:
        pieces = [_polygons(make_valid(shape(item))).intersection(envelope) for item in reader.iterShapes()]
    return _polygons(union_all(pieces)).normalize()


def _polygons(geometry: BaseGeometry) -> BaseGeometry:
    if isinstance(geometry, GeometryCollection):
        return union_all([_polygons(part) for part in geometry.geoms])
    if geometry.geom_type in ("Polygon", "MultiPolygon"):
        return geometry
    return GeometryCollection()
