"""Oracle of VariantGetTests: Spark 4.2's try_variant_get of variant values (parse_json texts and casts of typed
values) at paths, as every target type, rendered as text (binary as hex), into spark_variant_get.json; the values
themselves (each expression's bytes as Spark makes them) into spark_variant_values.parquet (column e: the expression,
v: its value; written unshredded). Values "string:TEXT" are the variant string TEXT.

Run with the Spark venv, from this folder:
    JAVA_HOME=$HOME/.local/jdk-21 ~/.cache/seseragi/spark-venv/bin/python variant_get_spark.py
"""
import json

from pyspark.sql import SparkSession

spark = SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false").config("spark.sql.session.timeZone", "UTC").getOrCreate()

values = [
    # parse_json texts
    "parse_json('null')", "parse_json('true')", "parse_json('false')", "parse_json('0')", "parse_json('1')", "parse_json('-128')",
    "parse_json('127')", "parse_json('128')", "parse_json('-32769')", "parse_json('2147483648')", "parse_json('9223372036854775807')",
    "parse_json('1.5')", "parse_json('-0.5')", "parse_json('2.675')", "parse_json('123.456')", "parse_json('1e10')", "parse_json('1.0E300')",
    "parse_json('12345678901234567890')", "parse_json('\"123\"')", "parse_json('\"-7\"')", "parse_json('\"1.5\"')", "parse_json('\"abc\"')",
    "parse_json('\"true\"')", "parse_json('\"false\"')", "parse_json('\"\"')", "parse_json('\" 42 \"')", "parse_json('\"2024-01-02\"')",
    "parse_json('\"2024-01-02 03:04:05\"')", "parse_json('\"2024-01-02T03:04:05Z\"')", "parse_json('\"2024-01-02 03:04:05.123456+09:00\"')",
    "parse_json('[1,2]')", "parse_json('{\"a\":1}')", "parse_json('\"東京\"')",
    # casts of typed values
    "cast(cast(1.5 as float) as variant)", "cast(cast(-3.75 as double) as variant)", "cast(double('NaN') as variant)",
    "cast(double('Infinity') as variant)", "cast(cast('2024-01-02' as date) as variant)", "cast(timestamp'2024-01-02 03:04:05.5' as variant)",
    "cast(timestamp_ntz'2024-01-02 03:04:05.5' as variant)", "cast(X'0102FF' as variant)", "cast(12.345BD as variant)",
    "cast(cast(99999999999999999999 as decimal(38,0)) as variant)", "cast(cast(-1.50 as decimal(4,2)) as variant)",
    "cast(cast(1 as tinyint) as variant)", "cast(cast(300 as smallint) as variant)", "cast(cast(70000 as int) as variant)",
    # doubles and floats at decimal rounding boundaries, floats widened
    "cast(cast(2.675 as double) as variant)", "cast(cast(0.125 as double) as variant)", "cast(cast(-0.125 as double) as variant)",
    "cast(cast(1.1 as float) as variant)", "cast(cast(0.1 as double) as variant)", "cast(cast(1e-7 as double) as variant)",
    "cast(cast(123456789.125 as double) as variant)", "cast(cast(-1e20 as double) as variant)",
    # a decimal at 10^precision, an instant below the microsecond before the epoch, a long a double rounds twice
    "parse_json('10')", "cast(cast(-5e-7 as double) as variant)", "cast(cast(1152921573326323713 as bigint) as variant)",
]
types = ["boolean", "tinyint", "smallint", "int", "bigint", "float", "double", "decimal(10,2)", "decimal(38,0)", "decimal(5,4)",
         "string", "binary", "date", "timestamp", "timestamp_ntz"]


def render(t):
    return "hex(r)" if t == "binary" else "cast(r as string)"


cells = []
for v in values:
    for t in types:
        row = spark.sql(f"select {render(t)} as s from (select try_variant_get({v}, '$', '{t}') as r)").collect()[0]
        cells.append({"value": v, "path": "$", "type": t, "result": row["s"]})

# Strings as Spark's casts parse them, and instants before the epoch.
extras = ["1", "0", "yes", "no", "t", "f", "y", "n", "TRUE", " true ", "+7", "007", "1e3", "-0", "0x1F", "1_000", "9223372036854775808",
          "NaN", "Infinity", "-Infinity", "inf", "1.5e2", ".5", "5.", "1,5", "2024-1-2", "2024-01-02T03", "2024-01-02 03:04",
          "2024-01-02T03:04:05.123", "2024-01-02 03:04:05.1234567", "2024-01-02 03:04:05 UTC", "2024-01-02T03:04:05-05:30",
          "2024-01-02 03:04:05+0900", "2024", "2024-01", "20240102", " 2024-01-02 ", "2024-02-30", "2024-01-02 24:00:00",
          "-2024-01-02", "1969-12-31 23:59:59.5", "2024-01-02 03:04:05 Asia/Tokyo", "2024-01-02 03:04:05GMT+01:00",
          "2024-01-02x", "2024-01-02 x", "2023-02-29", "2024-02-29", "1900-02-29", "2000-02-29"]
extra_types = ["boolean", "int", "bigint", "double", "float", "decimal(10,2)", "date", "timestamp", "timestamp_ntz"]
for text in extras:
    for t in extra_types:
        try:
            row = spark.sql(f"select cast(r as string) as s from (select try_variant_get(to_variant_object(named_struct('x', :v)), '$.x', '{t}') as r)", args={"v": text}).collect()[0]
            cells.append({"value": f"string:{text}", "path": "$", "type": t, "result": row["s"]})
        except Exception as e:
            cells.append({"value": f"string:{text}", "path": "$", "type": t, "error": str(e).split("\n")[0][:120]})
for ts in ["timestamp'1969-12-31 23:59:59.5'", "timestamp'1900-01-01 00:00:00.000001'", "timestamp'9999-12-31 23:59:59.999999'"]:
    for t in ["int", "bigint", "decimal(38,0)", "decimal(10,2)", "double", "date", "string", "timestamp_ntz"]:
        row = spark.sql(f"select cast(r as string) as s from (select try_variant_get(cast({ts} as variant), '$', '{t}') as r)").collect()[0]
        cells.append({"value": f"cast({ts} as variant)", "path": "$", "type": t, "result": row["s"]})

doc = "parse_json('{\"a\": {\"b c\": [10, {\"d\": \"x\"}]}, \"arr\": [1, [2, 3]], \"\": 5}')"
paths = ["$", "$.a", "$['a']", "$[\"a\"]", "$.a['b c']", "$.a['b c'][0]", "$.a['b c'][1].d", "$.a['b c'][2]", "$.arr[1][0]", "$.arr[-1]",
         "$.missing", "$.a.missing", "$.arr.x", "$[0]", "$['']", "$.a['b c'][1]"]
for p in paths:
    for t in ["string", "int", "variant"]:
        expr = f"try_variant_get({doc}, :p, '{t}')"
        try:
            r = spark.sql(f"select {'to_json(r)' if t == 'variant' else 'cast(r as string)'} as s from (select {expr} as r)", args={"p": p}).collect()[0]["s"]
            cells.append({"value": doc, "path": p, "type": t, "result": r})
        except Exception as e:
            cells.append({"value": doc, "path": p, "type": t, "error": str(e).split("\n")[0][:120]})
nulls = "parse_json('{\"n\": null, \"o\": {\"m\": null}}')"
for p in ["$", "$.n", "$.o", "$.o.m", "$.o.x"]:
    for t in ["string", "int", "variant"]:
        r = spark.sql(f"select {'to_json(r)' if t == 'variant' else 'cast(r as string)'} as s from (select try_variant_get({nulls}, :p, '{t}') as r)", args={"p": p}).collect()[0]["s"]
        cells.append({"value": nulls, "path": p, "type": t, "result": r})
bad = []
for p in ["a", "$.", "$[", "$[a]", "$['a", "$..a", "$.a b", "$[1.5]", " $.a"]:
    try:
        spark.sql(f"select try_variant_get({doc}, :p, 'int')", args={"p": p}).collect()
        bad.append({"path": p, "error": None})
    except Exception as e:
        bad.append({"path": p, "error": str(e).split("\n")[0][:120]})

exprs = sorted({c["value"] for c in cells if not c["value"].startswith("string:")})
spark.conf.set("spark.sql.variant.writeShredding.enabled", "false")
union = " union all ".join(f"select {i} as i, :e{i} as e, {e} as v" for i, e in enumerate(exprs))
import glob, os, shutil, tempfile
out = tempfile.mkdtemp()
spark.sql(union, args={f"e{i}": e for i, e in enumerate(exprs)}).coalesce(1).write.mode("overwrite").parquet(os.path.join(out, "values"))
shutil.copy(glob.glob(os.path.join(out, "values", "*.parquet"))[0], "spark_variant_values.parquet")
shutil.rmtree(out)

with open("spark_variant_get.json", "w") as w:
    json.dump({"cells": cells, "bad_paths": bad}, w, ensure_ascii=False, indent=0)
print(len(cells), "cells")
