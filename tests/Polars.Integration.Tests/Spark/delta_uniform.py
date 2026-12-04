"""Runs Spark SQL over Delta tables with UniForm (Iceberg) in Spark's session catalog, for the integration tests.

Delta converts a commit to Iceberg metadata only for a table in a catalog (Delta 4.4), and its Iceberg converter
(delta-iceberg 4.4.1) is built for Spark 4.1: this runs on the Spark 4.1 environment of the Iceberg oracles with
delta-spark_4.1 and delta-iceberg. The session catalog keeps no Iceberg pointer, so every converting commit writes the
table's Iceberg metadata whole (<table>/metadata/00000-<uuid>.metadata.json).

Usage: python -I delta_uniform.py <warehouse>, with a JSON list of statements on stdin. A statement starting with "Q:"
is a query whose rows (each one string column) are printed as one JSON line: {"rows": [...]}; "META:" + table name
prints the newest Iceberg metadata file of the table: {"rows": [path]}; the others are run. Times are in UTC.
"""
import glob
import json
import os
import sys

from pyspark.sql import SparkSession

warehouse = sys.argv[1]
statements = json.load(sys.stdin)
home = os.path.expanduser("~")
spark = (SparkSession.builder.master("local[2]")
         .config("spark.jars.packages", "io.delta:delta-spark_4.1_2.13:4.4.1,io.delta:delta-iceberg_2.13:4.4.1")
         .config("spark.jars.ivy", os.path.join(home, ".ivy2.5.2"))
         .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
         .config("spark.sql.warehouse.dir", warehouse)
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", "2")
         .config("spark.databricks.delta.snapshotPartitions", "2")
         .config("spark.ui.enabled", "false")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

for statement in statements:
    if statement.startswith("Q:"):
        rows = [str(r[0]) for r in spark.sql(statement[2:]).collect()]
        print(json.dumps({"rows": rows}), flush=True)
    elif statement.startswith("META:"):
        location = spark.sql(f"DESCRIBE DETAIL {statement[5:]}").collect()[0]["location"]
        root = location[len("file:"):] if location.startswith("file:") else location
        files = sorted(glob.glob(os.path.join(root, "metadata", "*.metadata.json")), key=os.path.getmtime)
        print(json.dumps({"rows": files[-1:]}), flush=True)
    else:
        spark.sql(statement)
