"""A top-level VARIANT column written by DuckDB 2.0 (shredded: its default), with DuckDB's own JSON of each value
(duckdb_variants.json) for ShreddedVariantTests.

Run with DuckDB 2.0 (~/.cache/seseragi/avro-venv), from this folder:
    python -I variant_duckdb.py
"""
import json

import duckdb

con = duckdb.connect()
query = """
select i, case i % 6
  when 0 then {'a': i, 'b': 'x' || i, 'n': {'k': [i, i + 1]}}::variant
  when 1 then {'a': 'text', 'c': true}::variant
  when 2 then (i * 1.5)::double::variant
  when 3 then null
  when 4 then [i::variant, 'mixed'::variant, {'z': i}::variant]::variant
  else ('s' || i)::variant end as v
from range(60) t(i)
"""
con.sql(f"copy ({query}) to 'duckdb_shredded.parquet'")
rows = [r[0] for r in con.sql("select v::json from 'duckdb_shredded.parquet' order by i").fetchall()]
with open("duckdb_variants.json", "w") as w:
    json.dump(rows, w)
import pyarrow.parquet as pq
for name in ["duckdb_shredded"]:
    print(name, pq.ParquetFile(name + ".parquet").schema_arrow.field("v").type)
