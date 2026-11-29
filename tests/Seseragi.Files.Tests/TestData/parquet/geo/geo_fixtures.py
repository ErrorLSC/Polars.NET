"""Geospatial fixtures for ParquetGeoTests (GeoParquet key-value metadata, nested GEOMETRY, precedence).

Run with pyarrow 26 + DuckDB 2.0 (~/.cache/seseragi/avro-venv), from this folder:
    python -I geo_fixtures.py
geo_spark.py makes the Spark-written files.
"""
import json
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


def write(table, name, kv):
    """Writes without ARROW:schema but with key-value metadata (write_table drops both under store_schema=False)."""
    with pq.ParquetWriter(name, table.schema, store_schema=False) as writer:
        writer.write_table(table)
        writer.add_key_value_metadata(kv)


def point(x, y):
    return b"\x01" + struct.pack("<I", 1) + struct.pack("<dd", x, y)


points = [point(1, 2), None, point(3, 4)]
projjson = {"type": "GeographicCRS", "name": "WGS 84", "id": {"authority": "EPSG", "code": 4326}}

# DuckDB's default COPY: plain binary + GeoParquet 1.0 "geo" key (crs absent: OGC:CRS84).
duckdb.connect().sql(
    "copy (select i, ('POINT(' || i || ' ' || (i * 2) || ')')::geometry as geom from range(3) t(i)) "
    "to 'duckdb_geoparquet_v1.parquet'")

# GeoParquet 1.1 by hand: crs null + spherical edges, a PROJJSON crs, native (non-WKB) encodings, a WKB column after
# a nested one (top-level positions), a missing column.
geo = {
    "version": "1.1.0",
    "primary_column": "g",
    "columns": {
        "g": {"encoding": "WKB", "crs": None, "edges": "spherical", "geometry_types": []},
        "h": {"encoding": "WKB", "crs": projjson, "geometry_types": ["Point"]},
        "p": {"encoding": "point", "geometry_types": ["Point"]},
        "k": {"encoding": "polygon", "geometry_types": ["Polygon"]},
        "after": {"encoding": "wkb", "crs": "EPSG:3857", "geometry_types": ["Point"]},
        "gone": {"encoding": "WKB", "geometry_types": []},
    },
}
xy = pa.struct([("x", pa.float64()), ("y", pa.float64())])
table = pa.table({
    "g": pa.array(points, pa.binary()),
    "h": pa.array(points, pa.binary()),
    "p": pa.array([{"x": 1.0, "y": 2.0}, None, {"x": 3.0, "y": 4.0}], xy),
    "k": pa.array(points, pa.binary()),
    "after": pa.array(points, pa.binary()),
    "s": pa.array(["a", "b", "c"]),
})
write(table, "geoparquet_1_1.parquet", {"geo": json.dumps(geo)})

# A "geo" key that is not JSON: nothing is tagged.
write(pa.table({"g": pa.array(points, pa.binary())}), "geoparquet_damaged.parquet", {"geo": "{not json"})

# Same schema elements as geoparquet_damaged, other key-value metadata: a valid "geo" key, and none at all.
write(pa.table({"g": pa.array(points, pa.binary())}), "geoparquet_single.parquet",
      {"geo": json.dumps({"version": "1.0.0", "primary_column": "g", "columns": {"g": {"encoding": "WKB", "geometry_types": []}}})})
write(pa.table({"g": pa.array(points, pa.binary())}), "plain_binary.parquet", {"note": "no geo"})

# GEOMETRY inside a list and a struct (crs written by pyarrow as the bare SRID "5070").
srid = Wkb(pa.binary(), b'{"crs": "5070", "crs_type": "srid"}')
element = pa.ExtensionArray.from_storage(srid, pa.array([point(1, 2), point(3, 4), point(5, 6)], pa.binary()))
nested = pa.table({
    "shapes": pa.ListArray.from_arrays(pa.array([0, 2, 3], pa.int32()), element),
    "place": pa.StructArray.from_arrays([pa.array([1, 2]), pa.ExtensionArray.from_storage(srid, pa.array([point(7, 8), None], pa.binary()))],
                                         ["id", "where"]),
})
pq.write_table(nested, "nested_geometry.parquet", store_schema=False)

# The logical type wins over a "geo" key that says otherwise (crs null there).
own = pa.ExtensionArray.from_storage(srid, pa.array(points, pa.binary()))
write(pa.table({"g": own}), "logical_and_geoparquet.parquet",
      {"geo": json.dumps({"version": "1.1.0", "primary_column": "g", "columns": {"g": {"encoding": "WKB", "crs": None, "geometry_types": []}}})})

# Row groups of two rows: [POINT (1 2), POINT (3 4)], [null, null], [POINT (50 60), null] (GEOMETRY, default crs).
crs84 = Wkb(pa.binary(), b'{"crs": "OGC:CRS84", "crs_type": "authority_code"}')
pq.write_table(pa.table({"g": pa.ExtensionArray.from_storage(crs84, pa.array([point(1, 2), point(3, 4), None, None, point(50, 60), None], pa.binary()))}),
               "row_groups.parquet", row_group_size=2, store_schema=False)

for name in ["row_groups", "duckdb_geoparquet_v1", "geoparquet_1_1", "geoparquet_damaged", "geoparquet_single", "plain_binary", "nested_geometry", "logical_and_geoparquet"]:
    f = pq.ParquetFile(name + ".parquet")
    print(name, [str(f.schema.column(i).logical_type) for i in range(len(f.schema))], (f.metadata.metadata or {}).get(b"geo", b"")[:80])
sys.stdout.flush()
