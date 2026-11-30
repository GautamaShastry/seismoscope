"""SYNTHETIC test fixtures. Not USGS data and not evidence of source behavior.

Shapes imitate the documented FDSN GeoJSON envelope so tests can exercise the
client; event values are invented. Kept inline (not as files) so that line-ending
conversion by git cannot change the exact bytes under test.
"""

from __future__ import annotations

# Noncanonical whitespace (tabs, irregular spacing, trailing newline), non-ASCII
# UTF-8 in "place", key order unlike json.dumps, and a feature with missing
# fields (mag null, no depth) that must be retained, not dropped.
SYNTHETIC_FEATURE_COLLECTION = (
    '{"type":  "FeatureCollection",\n'
    '\t"metadata": {"generated": 1700000000000, "count": 2, "title": "SYNTHETIC"},\n'
    '  "features": [\n'
    '    {"type": "Feature", "properties": {"mag": 2.71, "place": "5 km N of Cañada, CA (SYNTHETIC)",'
    ' "time": 1704067200123, "updated": 1704070000000, "type": "earthquake", "magType": "ml"},'
    ' "geometry": {"type": "Point", "coordinates": [-118.5, 34.25, 7.1]}, "id": "syn00000001"},\n'
    '    {"type":"Feature","properties":{"mag":null,"place":"SYNTHETIC 日本","time":1704067300000},'
    '"geometry":{"type":"Point","coordinates":[-119.0,35.0]},"id":"syn00000002"}\n'
    "  ],\n"
    '  "bbox": [-125, 32, -1, -114, 42, 700]\n'
    "}\n"
).encode("utf-8")

SYNTHETIC_FEATURE_COUNT = 2

SYNTHETIC_EMPTY_FEATURE_COLLECTION = b'{"type":"FeatureCollection","metadata":{"count":0},"features":[]}'

SYNTHETIC_COUNT_JSON = b'{"count": 1234, "maxAllowed": 20000}'
SYNTHETIC_COUNT_TEXT = b"1234\n"
