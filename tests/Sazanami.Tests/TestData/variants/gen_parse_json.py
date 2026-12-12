# Spark 4.1 parse_json bytes for a corpus of JSON texts (and which texts it refuses): the oracle of VariantJsonParserTests.
# Run: JAVA_HOME=<jdk 21> <Spark 4.1 venv>/bin/python -I gen_parse_json.py <dir>; then <venv with pyarrow>/bin/python -I to_jsonl.py <dir>
# (writes <dir>/parse_json.jsonl; copy it here).
# Then to_jsonl.py (pyarrow) writes <out>/parse_json.jsonl: {"json": text, "metadata": hex, "value": hex} or {"json": text, "error": first line}.
import os, sys, json, glob
from pyspark.sql import SparkSession
OUT = sys.argv[1]
HOME = os.path.expanduser("~")
spark = (SparkSession.builder.master("local[2]").appName("pj").config("spark.ui.enabled", "false")
    .config("spark.sql.session.timeZone", "UTC").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
def big_obj(n): return "{" + ",".join(f'"k{i:03d}":{i}' for i in range(n)) + "}"
cases = [
  "0", "-0", "1", "-1", "127", "128", "-128", "-129", "32767", "32768", "-32768", "-32769", "2147483647", "2147483648",
  "-2147483648", "-2147483649", "9223372036854775807", "-9223372036854775808", "9223372036854775808", "-9223372036854775809",
  "99999999999999999999999999999999999999", "999999999999999999999999999999999999999", "123456789012345678901234567890123456789012",
  "1.0", "0.1", "-0.0", "0.0", "2.5", "-2.5", "1.23456789", "1.234567890", "12345678.9", "123456789.0", "1234567890.12345678",
  "0.000000001", "0.0000000001", "12345678901234567890.5", "1.00000000000000000000000000000000000001", "0.000000000000000000000000000000000000001",
  "1e2", "1E2", "1e-2", "1.5e10", "-1.5E-10", "1e400", "-1e400", "1e-400", "4.9e-324", "1.7976931348623157e308", "0e0", "1.0e0",
  "true", "false", "null", '""', '"a"', '"' + "x" * 63 + '"', '"' + "x" * 64 + '"', '"é"', '"\\u00e9\\n\\t\\"\\\\\\/"', '"😀"', '"\\ud83d\\ude00"',
  "{}", "[]", '{"b":1,"a":2}', '{"a":{"c":[1,{"d":null}],"b":true},"a2":[]}', '[1,"two",3.0,null,{"x":[]},[[]]]',
  '{"z":1,"é":2,"a":3}', '{"\\uffff":1,"😀":2}', '{"a":1,"a":2}', '{"a":{"x":1},"b":{"x":2,"y":3}}', '{"y":1,"x":{"y":2,"z":3}}',
  "[" + ",".join(str(i) for i in range(300)) + "]", big_obj(256), big_obj(300), '"' + "y" * 300 + '"',
  "[" + ",".join('"' + "s" * 70 + '"' for _ in range(1000)) + "]",
  " { \"a\" : [ 1 , 2 ] } ", "\n1\n", "[[[[[[[[[[1]]]]]]]]]]",
  "{", "nan", "NaN", "01", "'a'", "[1,]", "{\"a\":1,}", "1 2", "", "Infinity", "-", "tru", "{\"a\"}", "\"\\x\"", "[1]]",
]
rows = []
for c in cases:
    try:
        r = spark.sql("SELECT parse_json(?) AS v", args=[c]).collect()
        rows.append((c, True))
    except Exception as e:
        rows.append((c, str(e).split("\n")[0][:300]))
good = [c for c, ok in rows if ok is True]
df = spark.createDataFrame([(i, c) for i, c in enumerate(good)], "i int, j string").selectExpr("i", "j", "parse_json(j) AS v")
path = os.path.join(OUT, "pj.parquet")
df.coalesce(1).write.mode("overwrite").parquet(path)
spark.stop()
json.dump(rows, open(os.path.join(OUT, "rows.json"), "w"))
print("cases", len(rows), "good", len(good))
