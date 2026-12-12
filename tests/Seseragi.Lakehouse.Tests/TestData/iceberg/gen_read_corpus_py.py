"""pyiceberg 0.12 tables for the Iceberg read corpus (written before gen_read_corpus.py, which dumps their rows
with Spark). SQL catalog on sqlite: metadata files named <n>-<uuid>.metadata.json, no version-hint.text.

Run: ~/.cache/seseragi/iceberg-venv/bin/python -I gen_read_corpus_py.py
Out: $ICE_CORPUS_ROOT (default /tmp/iceberg-corpus)/pyiceberg/{warehouse, catalog.db, tables.json}
"""
import datetime, decimal, json, os, shutil
import pyarrow as pa
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.expressions import EqualTo, GreaterThanOrEqual
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import BucketTransform, DayTransform, IdentityTransform
from pyiceberg.types import DecimalType, LongType, NestedField, StringType, TimestampType

ROOT = os.path.join(os.environ.get("ICE_CORPUS_ROOT", "/tmp/iceberg-corpus"), "pyiceberg")
shutil.rmtree(ROOT, ignore_errors=True)
os.makedirs(os.path.join(ROOT, "warehouse"))
catalog = SqlCatalog("py", uri=f"sqlite:///{ROOT}/catalog.db", warehouse=f"file://{ROOT}/warehouse")
catalog.create_namespace("db")

schema = Schema(
    NestedField(1, "id", LongType(), required=False),
    NestedField(2, "s", StringType(), required=False),
    NestedField(3, "ts", TimestampType(), required=False),
    NestedField(4, "dec", DecimalType(10, 2), required=False),
)
arrow = pa.schema([("id", pa.int64()), ("s", pa.string()), ("ts", pa.timestamp("us")), ("dec", pa.decimal128(10, 2))])


def rows(start, end):
    return pa.Table.from_pylist([{"id": i, "s": None if i % 4 == 0 else f"py{i}",
                                  "ts": datetime.datetime(2024, 5, 1) + datetime.timedelta(hours=7 * i),
                                  "dec": decimal.Decimal(f"{i}.25")} for i in range(start, end)], schema=arrow)


tables = []
for version, spec, notes in (
        (1, PartitionSpec(PartitionField(3, 1000, DayTransform(), "ts_day")), "days(ts); 2 appends; delete id = 3 (CoW); add column extra"),
        (2, PartitionSpec(PartitionField(1, 1000, BucketTransform(3), "id_bucket"), PartitionField(2, 1001, IdentityTransform(), "s")),
         "bucket(3, id), identity(s); 2 appends; overwrite id >= 15; delete id = 3 (CoW); add column extra")):
    name = f"py_v{version}"
    t = catalog.create_table(f"db.{name}", schema=schema, partition_spec=spec, properties={"format-version": str(version)})
    t.append(rows(0, 10))
    t.append(rows(10, 20))
    if version == 2:
        t.overwrite(rows(15, 18), overwrite_filter=GreaterThanOrEqual("id", 15))
    t.delete(EqualTo("id", 3))
    with t.update_schema() as u:
        u.add_column("extra", StringType())
    t = catalog.load_table(f"db.{name}")
    t.append(pa.Table.from_pylist([{"id": 100, "s": "after", "ts": datetime.datetime(2024, 6, 1), "dec": decimal.Decimal("1.00"), "extra": "x"}],
                                  schema=arrow.append(pa.field("extra", pa.string()))))
    t = catalog.load_table(f"db.{name}")
    tables.append({"name": name, "format_version": version, "metadata_location": t.metadata_location, "notes": notes})
    print("OK", name, t.metadata_location)

with open(os.path.join(ROOT, "tables.json"), "w") as f:
    json.dump(tables, f, indent=1)
