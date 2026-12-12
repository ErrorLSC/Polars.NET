"""Writes the tables PolarisFixture's tests read, through the catalog with the credentials it vends (pyiceberg 0.12).

Usage: python -I polaris_tables.py <catalog uri> <warehouse>
Prints one JSON line: the snapshots of sales.items and what pyiceberg plans for a filtered read of sales.eu.parts.
"""
import datetime
import json
import sys

import pyarrow as pa
from pyiceberg.catalog import load_catalog
from pyiceberg.expressions import EqualTo
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import BucketTransform, IdentityTransform
from pyiceberg.types import DateType, LongType, NestedField, StringType

uri, warehouse = sys.argv[1], sys.argv[2]
catalog = load_catalog("polaris", **{
    "type": "rest", "uri": uri, "warehouse": warehouse,
    "credential": "root:s3cr3t", "scope": "PRINCIPAL_ROLE:ALL",
    "header.X-Iceberg-Access-Delegation": "vended-credentials",
})
for ns in [("sales",), ("sales", "eu")]:
    catalog.create_namespace(ns)

# sales.items: two appends, then a copy-on-write delete of id 2
items = catalog.create_table(("sales", "items"), schema=Schema(
    NestedField(1, "id", LongType(), required=False), NestedField(2, "s", StringType(), required=False)))
items.append(pa.table({"id": pa.array([1, 2, 3], pa.int64()), "s": ["a", "b", "c"]}))
items.append(pa.table({"id": pa.array([4, 5], pa.int64()), "s": ["d", None]}))
items.delete(EqualTo("id", 2))
items = catalog.load_table(("sales", "items"))

# sales.eu.parts: bucket(4, id) and identity(dt); 40 rows, dt the 1st, 2nd or 3rd of January 2026 by id % 3
parts = catalog.create_table(("sales", "eu", "parts"), schema=Schema(
    NestedField(1, "id", LongType(), required=False), NestedField(2, "dt", DateType(), required=False),
    NestedField(3, "s", StringType(), required=False)),
    partition_spec=PartitionSpec(
        PartitionField(source_id=1, field_id=1000, transform=BucketTransform(4), name="id_bucket"),
        PartitionField(source_id=2, field_id=1001, transform=IdentityTransform(), name="dt")))
parts.append(pa.table({
    "id": pa.array(range(40), pa.int64()),
    "dt": [datetime.date(2026, 1, 1 + i % 3) for i in range(40)],
    "s": [f"v{i}" for i in range(40)]}))
parts = catalog.load_table(("sales", "eu", "parts"))

print(json.dumps({
    "items_snapshots": [s.snapshot_id for s in items.snapshots()],
    "parts_files": len(list(parts.scan().plan_files())),
    "parts_jan2_files": len(list(parts.scan(row_filter=EqualTo("dt", "2026-01-02")).plan_files())),
}))
