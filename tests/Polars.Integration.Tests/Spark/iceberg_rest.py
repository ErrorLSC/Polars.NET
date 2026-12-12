"""Runs Spark SQL against an Iceberg REST catalog (Spark 4.1 + Iceberg 1.12) for the integration tests.

Usage: python -I iceberg_rest.py <catalog-uri>, with a JSON list of statements on stdin. A statement starting with
"Q:" is a query whose rows (each one string column) are printed as one JSON line: {"rows": [...]}; the others are run.
Times are in UTC (spark.sql.session.timeZone).
"""
import json
import os
import sys

from pyspark.sql import SparkSession

uri = sys.argv[1]
statements = json.load(sys.stdin)
home = os.path.expanduser("~")
spark = (SparkSession.builder.master("local[2]")
         .config("spark.jars.packages", "org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0")
         .config("spark.jars.ivy", os.path.join(home, ".ivy2.5.2"))
         .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
         .config("spark.sql.catalog.rest", "org.apache.iceberg.spark.SparkCatalog")
         .config("spark.sql.catalog.rest.type", "rest")
         .config("spark.sql.catalog.rest.uri", uri)
         .config("spark.sql.catalog.rest.cache-enabled", "false")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", "2")
         .config("spark.ui.enabled", "false")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
for statement in statements:
    if statement.startswith("Q:"):
        rows = [row[0] for row in spark.sql(statement[2:]).collect()]
        print(json.dumps({"rows": rows}), flush=True)
    else:
        spark.sql(statement)
spark.stop()
