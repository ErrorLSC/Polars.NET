"""Runs Spark SQL over Delta tables with UniForm (Iceberg) in Spark's session catalog, for the integration tests.

Delta converts a commit to Iceberg metadata only for a table in a catalog (Delta 4.4), and its Iceberg converter
(delta-iceberg 4.4.1) is built for Spark 4.1: this runs on the Spark 4.1 environment of the Iceberg oracles with
delta-spark_4.1 and delta-iceberg. The session catalog keeps no Iceberg pointer, so every converting commit writes the
table's Iceberg metadata whole (<table>/metadata/00000-<uuid>.metadata.json).

Usage: python -I delta_uniform.py <warehouse>, with a JSON list of statements on stdin. A statement starting with "Q:"
is a query whose rows (each one string column) are printed as one JSON line: {"rows": [...]}; "META:" + table name
prints the newest Iceberg metadata file of the table: {"rows": [path]}; the others are run. Times are in UTC.

With "uc=<url>" in place of the warehouse, tables can be Unity Catalog's (the UC connector 0.7 on the classpath, which
keeps the Iceberg pointer with each commit): "UC:" + catalog name makes that catalog Spark's catalog of the name.
Iceberg's Spark runtime reads Iceberg tables: "ICE:" + a metadata file prints the rows of that table, each as its JSON
text (sorted).
"""
import glob
import json
import os
import sys

from pyspark.sql import SparkSession

argument = sys.argv[1]
uc = argument[len("uc="):] if argument.startswith("uc=") else None
warehouse = os.path.join(os.path.expanduser("~"), ".cache", "seseragi", "spark-warehouse-uc") if uc else argument
statements = json.load(sys.stdin)
home = os.path.expanduser("~")
packages = ["io.delta:delta-spark_4.1_2.13:4.4.1", "io.delta:delta-iceberg_2.13:4.4.1",
            "org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0"]
if uc:
    packages.append("io.unitycatalog:unitycatalog-spark_4.1_2.13:0.7.0")
spark = (SparkSession.builder.master("local[2]")
         .config("spark.jars.packages", ",".join(packages))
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
    if statement.startswith("UC:"):
        name = statement[3:]
        spark.conf.set(f"spark.sql.catalog.{name}", "io.unitycatalog.spark.UCSingleCatalog")
        spark.conf.set(f"spark.sql.catalog.{name}.uri", uc)
        spark.conf.set(f"spark.sql.catalog.{name}.token", "")
    elif statement.startswith("ICE:"):
        frame = spark.read.format("iceberg").load(statement[4:])
        print(json.dumps({"rows": sorted(frame.toJSON().collect())}), flush=True)
    elif statement.startswith("Q:"):
        rows = [str(r[0]) for r in spark.sql(statement[2:]).collect()]
        print(json.dumps({"rows": rows}), flush=True)
    elif statement.startswith("META:"):
        location = spark.sql(f"DESCRIBE DETAIL {statement[5:]}").collect()[0]["location"]
        root = location[len("file:"):] if location.startswith("file:") else location
        files = sorted(glob.glob(os.path.join(root, "metadata", "*.metadata.json")), key=os.path.getmtime)
        print(json.dumps({"rows": files[-1:]}), flush=True)
    else:
        spark.sql(statement)
