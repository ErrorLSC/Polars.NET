"""Iceberg tables whose files lie in several buckets of one S3 store (MinIO), with pyiceberg 0.12, for the integration tests.

Usage:
  python -I pyiceberg_buckets.py read <metadata file> <endpoint> <access key> <secret>
      Prints {"rows": [...]}: each row a JSON object's text, sorted.
  python -I pyiceberg_buckets.py add_files <warehouse s3://a/w> <data directory s3://b/d> <endpoint> <access key> <secret>
      Writes two Parquet files (ids 1..4) under the data directory, makes a table in a SQL catalog over the warehouse,
      adds those files (add_files) and appends ids 5..6 (written under the warehouse); prints {"metadata": location}.
"""
import json
import sys
import tempfile

import pyarrow as pa
import pyarrow.parquet as pq
from pyarrow import fs as pafs
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.table import StaticTable


def properties(endpoint, key, secret):
    return {"s3.endpoint": endpoint, "s3.access-key-id": key, "s3.secret-access-key": secret, "s3.region": "us-east-1"}


def rows_of(arrow):
    return sorted(json.dumps(r, sort_keys=True) for r in arrow.to_pylist())


SCHEMA = pa.schema([("id", pa.int64()), ("s", pa.string()), ("part", pa.string())])


def batch(ids):
    return pa.table({"id": ids, "s": [f"s{i}" for i in ids], "part": ["a" if i % 2 else "b" for i in ids]}, schema=SCHEMA)


command = sys.argv[1]
if command == "read":
    metadata, endpoint, key, secret = sys.argv[2:6]
    table = StaticTable.from_metadata(metadata, properties=properties(endpoint, key, secret))
    print(json.dumps({"rows": rows_of(table.scan().to_arrow())}))
elif command == "add_files":
    warehouse, data, endpoint, key, secret = sys.argv[2:7]
    host = endpoint.split("://", 1)[1]
    s3 = pafs.S3FileSystem(endpoint_override=host, scheme="http", access_key=key, secret_key=secret, region="us-east-1")
    files = []
    for n, ids in enumerate([[1, 2], [3, 4]]):
        path = f"{data.rstrip('/')}/f{n}.parquet"
        pq.write_table(batch(ids), path[len("s3://"):], filesystem=s3)
        files.append(path)
    catalog = SqlCatalog("buckets", uri=f"sqlite:///{tempfile.mkdtemp()}/catalog.db", warehouse=warehouse, **properties(endpoint, key, secret))
    catalog.create_namespace("ns")
    table = catalog.create_table("ns.t", schema=SCHEMA, properties={"format-version": "2"})
    table.add_files(files)
    table.append(batch([5, 6]))
    print(json.dumps({"metadata": table.metadata_location}))
else:
    raise SystemExit(f"unknown command {command}")
