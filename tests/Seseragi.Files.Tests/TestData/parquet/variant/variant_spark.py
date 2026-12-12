"""Spark 4.2 VARIANT fixtures for ShreddedVariantTests, with Spark's to_json of every value (spark_to_json.json).

- spark_plain.parquet: written with shredding off: variants unshredded ((value, metadata) order) at the top level,
  in a struct, in an array and as map values.
- spark_nested.parquet: the same rows written with shredding on: Spark shreds the struct's variant (s.w), not the
  mixed top-level one nor array elements or map values.
- spark_shredded.parquet: shredding on: a homogeneous object column Spark shreds (inferred schema), and a mixed one.

Run with the Spark venv, from this folder:
    JAVA_HOME=$HOME/.local/jdk-21 ~/.cache/seseragi/spark-venv/bin/python variant_spark.py
"""
import glob
import json
import os
import shutil
import tempfile

from pyspark.sql import SparkSession

spark = SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false").config("spark.sql.session.timeZone", "UTC").getOrCreate()
out = tempfile.mkdtemp()
json_of = {}

mixed = """case id % 6
  when 0 then '{"a": 1, "b": "x", "c": [1, 2.5, null]}'
  when 1 then '-12.345'
  when 2 then '"text with \\\\"quotes\\\\" and 東京"'
  when 3 then 'null'
  when 4 then '[{"k": true}, {"k": false, "z": 1e300}]'
  else '{"nested": {"deep": {"x": 12345678901234567890}}}' end"""

plain = spark.sql(f"""select id, parse_json({mixed}) v,
  named_struct('n', id, 'w', parse_json(concat('{{"i":', id, '}}'))) s,
  array(parse_json(cast(id as string)), parse_json('"e"')) a,
  map('k', parse_json(concat('[', id, ']'))) m
  from range(24)""")
shredded = spark.sql(f"""select id, parse_json(concat('{{"a":', id, ',"b":"x', id, '","t":"2024-01-0', id % 9 + 1, '"}}')) o,
  parse_json({mixed}) v from range(1000)""")

for name, df, cols, shred in [("spark_plain", plain, ["v", "s.w", "a", "m"], "false"), ("spark_nested", plain, ["v", "s.w", "a", "m"], "true"),
                              ("spark_shredded", shredded, ["o", "v"], "true")]:
    spark.conf.set("spark.sql.variant.writeShredding.enabled", shred)  # read when the files are written
    df.coalesce(1).write.mode("overwrite").parquet(os.path.join(out, name))
    shutil.copy(glob.glob(os.path.join(out, name, "*.parquet"))[0], name + ".parquet")
    rows = spark.read.parquet(name + ".parquet").orderBy("id").selectExpr("id", *[f"to_json({c}) as `{c}`" for c in cols]).collect()
    json_of[name] = [{k: r[k] for k in ["id", *cols]} for r in rows]

with open("spark_to_json.json", "w") as w:
    json.dump(json_of, w, ensure_ascii=False, indent=0)
shutil.rmtree(out)
