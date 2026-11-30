"""Runs Spark SQL over Iceberg tables at paths (a Hadoop catalog: Spark 4.1 + Iceberg 1.12) for the integration tests.

Usage: python -I iceberg_path.py <warehouse>, with a JSON list of statements on stdin. The catalog is `local`: the table
`local.db.t` is the directory <warehouse>/db/t. A statement starting with "Q:" is a query whose rows (each one string
column) are printed as one JSON line: {"rows": [...]}; with "T:" (DESCRIBE, SHOW ...) each row's columns are joined by
tabs; the others are run. Times are in UTC (spark.sql.session.timeZone).
"""
import json
import os
import sys

from pyspark.sql import SparkSession

warehouse = sys.argv[1]
statements = json.load(sys.stdin)
home = os.path.expanduser("~")
spark = (SparkSession.builder.master("local[2]")
         .config("spark.jars.packages", "org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0")
         .config("spark.jars.ivy", os.path.join(home, ".ivy2.5.2"))
         .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
         .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
         .config("spark.sql.catalog.local.type", "hadoop")
         .config("spark.sql.catalog.local.warehouse", warehouse)
         .config("spark.sql.catalog.local.cache-enabled", "false")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", "2")
         .config("spark.ui.enabled", "false")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
for statement in statements:
    if statement.startswith("Q:"):
        rows = [row[0] for row in spark.sql(statement[2:]).collect()]
        print(json.dumps({"rows": rows}), flush=True)
    elif statement.startswith("T:"):
        rows = ["\t".join("" if v is None else str(v) for v in row) for row in spark.sql(statement[2:]).collect()]
        print(json.dumps({"rows": rows}), flush=True)
    else:
        spark.sql(statement)
spark.stop()
