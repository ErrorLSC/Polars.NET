"""Oracle of ParquetGeoTests: the geospatial statistics pyarrow 26 reads from each fixture with GEOMETRY / GEOGRAPHY
columns, per row group and column (bbox or null, type codes or null), into geo_stats.json.

Run with pyarrow 26 (~/.cache/seseragi/avro-venv), from this folder:
    python -I geo_stats_oracle.py
"""
import glob
import json
import os

import pyarrow.parquet as pq

root = os.path.dirname(os.path.abspath(__file__))
files = sorted(glob.glob(os.path.join(root, "..", "apache", "data", "geospatial", "*.parquet")) + glob.glob(os.path.join(root, "*.parquet")))
out = {}
for path in files:
    f = pq.ParquetFile(path)
    meta = f.metadata
    groups = []
    for g in range(meta.num_row_groups):
        columns = {}
        for c in range(meta.num_columns):
            chunk = meta.row_group(g).column(c)
            stats = chunk.geo_statistics
            if stats is None:
                continue
            box = None
            if stats.xmin is not None:
                box = [stats.xmin, stats.xmax, stats.ymin, stats.ymax, stats.zmin, stats.zmax, stats.mmin, stats.mmax]
            columns[chunk.path_in_schema] = {"bbox": box, "types": stats.geospatial_types,
                                             "nulls": chunk.statistics.null_count if chunk.statistics is not None and chunk.statistics.has_null_count else None,
                                             "values": chunk.num_values}
        groups.append(columns)
    name = os.path.relpath(os.path.abspath(path), os.path.join(root, "..")).replace(os.sep, "/")
    if any(groups):
        out[name] = groups
with open(os.path.join(root, "geo_stats.json"), "w") as w:
    json.dump(out, w, indent=1, allow_nan=True)
print({k: len(v) for k, v in out.items()})
