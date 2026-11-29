"""Spark 4.2 geospatial fixtures for ParquetGeoTests: GEOMETRY(crs=SRID:0) and GEOGRAPHY(crs=OGC:CRS84).

Run with the Spark venv, from this folder:
    JAVA_HOME=$HOME/.local/jdk-21 ~/.cache/seseragi/spark-venv/bin/python geo_spark.py
"""
import glob
import os
import shutil
import tempfile

from pyspark.sql import SparkSession

spark = SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false").getOrCreate()
out = tempfile.mkdtemp()
point = "X'0101000000000000000000F03F0000000000000040'"  # POINT (1 2)
for name, sql in [("spark_geometry_srid0", f"select st_geomfromwkb({point}) g"),
                  ("spark_geography", f"select st_geogfromwkb({point}) g")]:
    spark.sql(sql).coalesce(1).write.mode("overwrite").parquet(os.path.join(out, name))
    shutil.copy(glob.glob(os.path.join(out, name, "*.parquet"))[0], name + ".parquet")
shutil.rmtree(out)
