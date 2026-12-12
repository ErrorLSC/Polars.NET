"""Oracle of the geography bounding boxes: SedonaDB 0.5 (s2geography) writes random GEOGRAPHY values (spherical edges)
with geospatial statistics: sedona_geography_rows.parquet one geometry per row group (each box a geometry's), and
sedona_geography_groups.parquet ten of one kind near one longitude per row group (boxes of unions). The statistics
pyarrow reads back, per row group, go to the .json of the same name with the values' WKT ([xmin, xmax, ymin, ymax,
zmin, zmax] or null, and the type codes).

The values: points and multipoints, short and long lines (some across the antimeridian, some over a pole), small
polygons of either orientation, polygons around a pole (with and without a hole), collections, Z values, empty
geometries and nulls; seeded, so the file is the same each run.

Run with SedonaDB (pip install sedonadb pyarrow; ~/.cache/seseragi/sedona-venv), from this folder:
    python -I sedona_geography.py
"""
import json
import os
import random
import warnings

import pyarrow.parquet as pq
import sedonadb

warnings.simplefilter("ignore")  # PROJ / GDAL are not needed
random.seed(20261129)
root = os.path.dirname(os.path.abspath(__file__))


def lon():
    return round(random.uniform(-180, 180), 6)


def lat(limit=85):
    return round(random.uniform(-limit, limit), 6)


def pt():
    return f"{lon()} {lat()}"


def shape():
    k = random.randrange(13)
    if k == 0:
        return f"POINT ({pt()})"
    if k == 1:
        return "MULTIPOINT (" + ", ".join(f"({pt()})" for _ in range(random.randint(2, 4))) + ")"
    if k == 2:  # short line
        x, y = lon(), lat()
        return f"LINESTRING ({x} {y}, {round(min(180, x + random.uniform(-5, 5)), 6)} {round(max(-89, min(89, y + random.uniform(-5, 5))), 6)})"
    if k == 3:  # across the antimeridian
        return f"LINESTRING ({round(random.uniform(150, 179), 6)} {lat()}, {round(random.uniform(-179, -150), 6)} {lat()})"
    if k == 4:  # long line, high latitudes (the arc bulges toward the pole)
        y = round(random.uniform(30, 80), 6) * random.choice([1, -1])
        x = lon()
        return f"LINESTRING ({x} {y}, {round(((x + random.uniform(60, 170) + 180) % 360) - 180, 6)} {y})"
    if k == 5:  # over a pole
        x = round(random.uniform(-180, 0), 6)
        y = round(random.uniform(60, 85), 6) * random.choice([1, -1])
        return f"LINESTRING ({x} {y}, {round(x + 180, 6)} {y})"
    if k == 6:  # polyline of several vertices
        return "LINESTRING (" + ", ".join(pt() for _ in range(random.randint(3, 6))) + ")"
    if k == 7:  # small quadrilateral, either orientation
        x, y, w, h = round(random.uniform(-170, 160), 6), lat(80), round(random.uniform(0.5, 9), 6), round(random.uniform(0.5, 9), 6)
        ring = [(x, y), (x + w, y), (x + w, y + h), (x, y + h)]
        if random.random() < 0.5:
            ring.reverse()
        ring.append(ring[0])
        return "POLYGON ((" + ", ".join(f"{round(a, 6)} {round(min(89, b), 6)}" for a, b in ring) + "))"
    if k == 8:  # around a pole
        y = round(random.uniform(50, 85), 6) * random.choice([1, -1])
        xs = sorted(lon() for _ in range(5))
        if random.random() < 0.5:
            xs.reverse()
        return "POLYGON ((" + ", ".join(f"{x} {y}" for x in xs + [xs[0]]) + "))"
    if k == 9:  # around a pole, with a hole around it too
        y = round(random.uniform(40, 60), 6)
        return f"POLYGON ((0 {y}, 90 {y}, 180 {y}, -90 {y}, 0 {y}), (0 {y + 20}, -90 {y + 20}, 180 {y + 20}, 90 {y + 20}, 0 {y + 20}))"
    if k == 10:
        return f"GEOMETRYCOLLECTION (POINT ({pt()}), LINESTRING ({pt()}, {pt()}))"
    if k == 11:
        return f"LINESTRING Z ({pt()} {round(random.uniform(-100, 100), 3)}, {pt()} {round(random.uniform(-100, 100), 3)})"
    return random.choice(["POINT EMPTY", "LINESTRING EMPTY", None])


def window(k, x0):
    """A shape of kind k near longitude x0 (a 40-degree window), so that a group's box says something."""
    for _ in range(100):
        w = shape_of(k)
        if w is None or "EMPTY" in w:
            return w
        xs = [float(t.split()[0].strip("(")) for t in w.replace("(", " (").split(",") if t.strip() and t.strip()[0] in "-0123456789(" and len(t.split()) >= 2]
        if all(abs(((x - x0 + 180) % 360) - 180) <= 20 for x in xs):
            return w
    return shape_of(0)


def shape_of(k):
    global shape_kind
    shape_kind = k
    return shape()


shape_kind = None
_random_kind = random.randrange
random.randrange = lambda n: shape_kind if (n == 13 and shape_kind is not None) else _random_kind(n)


def write(name, rows, group):
    con = sedonadb.connect()
    values = " union all ".join(
        f"select {i} i, " + ("ST_GeogFromWKT(NULL)" if w is None else f"ST_GeogFromWKT('{w}')") + " g" for i, w in enumerate(rows))
    path = os.path.join(root, name + ".parquet")
    con.sql(f"select g from ({values}) order by i").to_parquet(path, geoparquet_version="2.0", max_row_group_size=group)
    meta = pq.ParquetFile(path).metadata
    groups = []
    for g in range(meta.num_row_groups):
        s = meta.row_group(g).column(0).geo_statistics
        box = None if s is None or s.xmin is None else [s.xmin, s.xmax, s.ymin, s.ymax, s.zmin, s.zmax]
        groups.append({"rows": meta.row_group(g).num_rows, "bbox": box, "types": None if s is None else s.geospatial_types})
    json.dump({"wkt": rows, "groups": groups}, open(os.path.join(root, name + ".json"), "w"), indent=1)
    print(name, meta.num_row_groups, "row groups;", pq.ParquetFile(path).schema.column(0).logical_type,
          sum(1 for g in groups if g["bbox"] and g["bbox"][:4] != [-180.0, 180.0, -90.0, 90.0]), "boxes smaller than the globe")


# One geometry per row group: each box is one geometry's.
shape_kind = None
write("sedona_geography_rows", [shape() for _ in range(400)], 1)
# Groups of one kind near one longitude (kinds 0-11 by turns, the window anywhere, the antimeridian too): boxes of
# unions (in row order, as S2 unites longitude intervals).
rows = []
for g in range(24):
    k, x0 = g % 12, random.choice([lon(), 175.0, -175.0])
    rows += [window(k, x0) for _ in range(10)]
shape_kind = None
write("sedona_geography_groups", rows, 10)
