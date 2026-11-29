"""Reads the GEOMETRY / GEOGRAPHY / VARIANT files ParquetWriterGeoVariantTests wrote, with pyarrow 26 and DuckDB 2.0.

Usage: python -I geo_variant_interop.py <dir>

- geometry.parquet: pyarrow reads GEOMETRY(crs=srid:5070), the geoarrow.wkb extension (registered here) with
  {"crs": "5070", "crs_type": "srid"}, and per row group the geospatial statistics equal the box and types computed
  here from the values (points, lines, Z); DuckDB's parquet_metadata shows the same boxes and reads every value.
- geography.parquet: GEOGRAPHY (spherical): per row group the types, and a box (on the sphere; longitudes may wrap
  around the antimeridian) holding every vertex.
- variant.parquet and shredded.parquet: DuckDB reads the VARIANT column as the values in variants.json (JSON
  compared as values); pyarrow sees the VARIANT annotation.
Mismatches are printed and fail the script.
"""
import json
import math
import os
import struct
import sys

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq


class Wkb(pa.ExtensionType):
    def __init__(self, storage=pa.binary(), meta=b""):
        self.meta = meta
        super().__init__(storage, "geoarrow.wkb")

    def __arrow_ext_serialize__(self):
        return self.meta

    @classmethod
    def __arrow_ext_deserialize__(cls, storage, serialized):
        return Wkb(storage, serialized)


pa.register_extension_type(Wkb())
d = sys.argv[1]
problems = []


def bounds(wkbs):
    """The box (x, y, z ranges) and type codes of points and lines (little-endian WKB)."""
    xs, ys, zs, types = [], [], [], set()
    for w in wkbs:
        if w is None:
            continue
        code = struct.unpack_from("<I", w, 1)[0]
        types.add(code)
        dims = 3 if code >= 1000 else 2
        if code % 1000 == 1:
            coords = [struct.unpack_from("<" + "d" * dims, w, 5)]
        else:
            n = struct.unpack_from("<I", w, 5)[0]
            coords = [struct.unpack_from("<" + "d" * dims, w, 9 + 8 * dims * i) for i in range(n)]
        for c in coords:
            xs.append(c[0])
            ys.append(c[1])
            if dims == 3:
                zs.append(c[2])
    box = (min(xs), max(xs), min(ys), max(ys), min(zs) if zs else None, max(zs) if zs else None) if xs else None
    return box, sorted(types)


def holds(box, wkbs):
    """Whether a geography box (xmin > xmax: across the antimeridian) holds every vertex."""
    xmin, xmax, ymin, ymax = box[:4]
    for w in wkbs:
        if w is None:
            continue
        code = struct.unpack_from("<I", w, 1)[0]
        dims = 3 if code >= 1000 else 2
        n = 1 if code % 1000 == 1 else struct.unpack_from("<I", w, 5)[0]
        start = 5 if code % 1000 == 1 else 9
        for i in range(n):
            x, y = struct.unpack_from("<dd", w, start + 8 * dims * i)
            x, y = math.remainder(x, 360) if not -180 <= x <= 180 else x, max(-90.0, min(90.0, y))  # as S2 normalizes
            inside_x = xmin <= x <= xmax if xmin <= xmax else x >= xmin or x <= xmax
            if not (inside_x and ymin <= y <= ymax):
                return False
    return True


for name, geography in [("geometry", False), ("geography", True)]:
    path = os.path.join(d, name + ".parquet")
    f = pq.ParquetFile(path)
    logical = str(f.schema.column(0).logical_type)
    want = "Geography(crs=, algorithm=spherical)" if geography else "Geometry(crs=srid:5070)"
    if logical != want:
        problems.append(f"{name}: logical type {logical}, expected {want}")
    if not geography:
        meta = json.loads(pq.read_table(path, arrow_extensions_enabled=True).schema.field("g").type.meta)
        if meta != {"crs": "5070", "crs_type": "srid"}:
            problems.append(f"{name}: geoarrow metadata {meta}")
    values = pq.read_table(path).column("g").to_pylist()
    con = duckdb.connect()
    duck = {r[0]: r[1] for r in con.sql(f"select row_group_id, geo_bbox from parquet_metadata('{path}')").fetchall()}
    for g in range(f.metadata.num_row_groups):
        rows = values[g * 50:(g + 1) * 50]
        box, types = bounds(rows)
        stats = f.metadata.row_group(g).column(0).geo_statistics
        if stats is None:
            problems.append(f"{name} group {g}: no geospatial statistics")
            continue
        if sorted(stats.geospatial_types or []) != types:  # none or empty: not known (a chunk of nulls)
            problems.append(f"{name} group {g}: types {stats.geospatial_types}, expected {types}")
        got = None if stats.xmin is None else (stats.xmin, stats.xmax, stats.ymin, stats.ymax, stats.zmin, stats.zmax)
        if geography:
            if (got is None) != (box is None) or got is not None and not holds(got, rows):
                problems.append(f"{name} group {g}: box {got} does not hold every vertex")
        elif box != got:
            problems.append(f"{name} group {g}: box {got}, expected {box}")
        if not geography and box is not None:
            b = duck[g]
            if b is None or (b["xmin"], b["xmax"], b["ymin"], b["ymax"]) != box[:4]:
                problems.append(f"{name} group {g}: DuckDB box {b}, expected {box[:4]}")
        if f.metadata.row_group(g).column(0).statistics.null_count != sum(v is None for v in rows):
            problems.append(f"{name} group {g}: null count")
    if con.sql(f"select count(g) from '{path}'").fetchall()[0][0] != sum(v is not None for v in values):
        problems.append(f"{name}: DuckDB reads another number of geometries")

expected = [None if v is None else json.loads(v) for v in json.load(open(os.path.join(d, "variants.json")))]
for name in ["variant", "shredded"]:
    path = os.path.join(d, name + ".parquet")
    rows = duckdb.connect().sql(f"select v::json from '{path}'").fetchall()
    got = [None if r[0] is None else json.loads(r[0]) for r in rows]
    if got != expected:
        problems.append(f"{name}: DuckDB reads {got}, expected {expected}")
    if "Variant(1)" not in str(pq.ParquetFile(path).schema):
        problems.append(f"{name}: no VARIANT annotation")

for p in problems:
    print(p)
sys.exit(1 if problems else 0)
