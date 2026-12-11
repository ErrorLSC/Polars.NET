"""Spark 4.2's casts of date and timestamp text, for SparkDatesTests (spark_dates.jsonl).

Run with the local Spark venv (JDK 21):
    JAVA_HOME=$HOME/.local/jdk-21 ~/.cache/seseragi/spark-venv/bin/python gen_spark_dates.py
Each line: {"s": text, "date": days or null, "ts": micros (session time zone UTC) or null, "ntz": micros or null,
"date_text", "ts_text", "ntz_text": the same values cast back to text}, from CAST(s AS DATE), CAST(s AS TIMESTAMP) and
CAST(s AS TIMESTAMP_NTZ), non-ANSI (null when Spark cannot read it).
spark_dates_zones.jsonl: {"zone": session time zone, "s": text, "ts": micros or null}, CAST(s AS TIMESTAMP) under
other session time zones (text without a zone is a wall time there: gaps and overlaps of daylight saving time).
"""
import itertools, json
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

out = set()
dates = ["2024-01-01", "2024-1-1", "2024-01-1", "2024-1-01", "0001-01-01", "9999-12-31", "0000-01-01", "10000-01-01",
         "+2024-01-01", "-0001-01-01", "2024-02-29", "2023-02-29", "2024-02-30", "2024-13-01", "2024-00-10", "2024", "2024-03",
         "202-01-01", "1969-12-31", "1582-10-10", "2024-001-01", "2024-01-001", "1234567-01-01", "12345678-01-01",
         "2024/01/01", "20240101", "2024-01-01x"]
times = ["", "00:00:00", "12:34:56", "1:2:3", "12", "12:34", "23:59:59", "24:00:00", "12:60:00", "12:34:60", "00:00:00.1",
         "00:00:00.123", "00:00:00.123456", "00:00:00.1234567", "00:00:00.123456789", "00:00:00.1234567891", "00:00:00.",
         "12:34:56.999999"]
zones = ["", "Z", "z", " Z", "+05", "+5", "+05:30", "+0530", "+05:30:15", "+053015", "-00:00", "+18", "+19", "-08:00",
         " +08:00", "UTC", "UTC+8", "UTC+08:00", "GMT", "GMT-05:00", "UT", "UT+1", "EST", "PST", "Asia/Tokyo",
         "Europe/Paris", " Asia/Tokyo", "Mars/Base", "+5:30", "+05:3"]
out.update(dates)
for d, sep, t, z in itertools.product(["2024-01-01", "1969-12-31", "0001-01-01"], [" ", "T"], times, zones):
    if t or z:
        out.add(d + (sep + t if t else "") + z)
out.update(["  2024-01-01 00:00:00  ", "\t2024-01-01T00:00:00Z", "2024-01-01 00:00:00\n", "2024-01-01 foo", "2024-01-01T",
            "2024-01-01 ", "2024-01-01T00:00Z", "2024-01-01T00Z", "2024-01-01 00:00 +05:00", "Jan 1 2024", "", "T12:34:56",
            "12:34:56", "2024-01-01  00:00:00", "2024-01-01t00:00:00z", "2024-01-01T00:00:00 GMT", " 2024-01-01",
            "2024-01-01T00:00:00.000+08:00", "1970-01-01T00:00:00.123456Z", "999999-12-31T23:59:59Z", "-290308-12-21T19:59:06Z",
            "294247-01-10T04:00:54.775807Z", "294247-01-10T04:00:54.775808Z",
            # Java multiplies the seconds before it adds the fraction: just below the range, a fraction cannot save it
            "-290308-12-21T19:59:05Z", "-290308-12-21T19:59:05.5Z", "-290308-12-21T19:59:05.999999Z",
            # yyyy and yyyy-m[m] take the whole text, even before a space or T
            "2024 12", "2024T", "2024-03T00", "2024-03 foo", "2024-3 1"])
short = ["ACT", "AET", "AGT", "ART", "AST", "BET", "BST", "CAT", "CNT", "CST", "CTT", "EAT", "ECT", "IET", "IST", "JST",
         "MIT", "NET", "NST", "PLT", "PNT", "PRT", "PST", "SST", "VST", "EST", "MST", "HST"]
for z in short:
    out.update(["2024-06-01 12:00:00 " + z, "2024-01-01T00:00:00" + z])
regions = ["Asia/Tokyo", "Europe/Paris", "America/New_York", "Asia/Kolkata", "Africa/Monrovia", "Europe/Amsterdam",
           "Asia/Shanghai", "America/Sao_Paulo", "Australia/Sydney", "Pacific/Apia", "Europe/Dublin", "America/St_Johns"]
for z in regions:
    for y in [1850, 1900, 1950, 1971, 1972, 1973, 1990, 2024]:  # past years only: future rules change with tzdata
        out.update([f"{y}-06-01 12:00:00 {z}", f"{y}-01-15T03:30:00{z}"])
out.update(["2024-03-10 02:30:00 America/New_York", "2024-03-10 01:59:59 America/New_York", "2024-03-10 03:00:00 America/New_York",
            "2024-11-03 01:30:00 America/New_York", "2024-11-03 00:59:59 America/New_York", "2024-11-03 02:00:00 America/New_York",
            "2024-03-31 02:30:00 Europe/Paris", "2024-10-27 02:30:00 Europe/Paris", "2011-12-30 12:00:00 Pacific/Apia",
            "2011-12-29 23:59:59 Pacific/Apia", "2024-10-06 02:15:00 Australia/Lord_Howe", "2024-04-07 01:45:00 Australia/Lord_Howe",
            "2024-01-01 00:00:00 GMT0", "2024-01-01 00:00:00 UTC0", "2024-01-01 00:00:00 Etc/GMT+5", "2024-01-01 00:00:00 utc",
            "2024-01-01 00:00:00 Tokyo Standard Time", "2024-01-01 00:00:00 UTC+18", "2024-01-01 00:00:00 UTC+18:01",
            "2024-01-01 00:00:00 +18:00", "2024-01-01 00:00:00 -18:00:00", "2024-01-01 00:00:00 +1:2", "2024-01-01 00:00:00 +01:2",
            "2024-01-01 00:00:00 UTC+5:30", "2024-01-01 00:00:00 GMT+5:3"])
corpus = sorted(out)

spark = (SparkSession.builder.master("local[2]").appName("spark-dates").config("spark.ui.enabled", "false")
         .config("spark.sql.session.timeZone", "UTC").config("spark.sql.ansi.enabled", "false").getOrCreate())
spark.createDataFrame([(i, s) for i, s in enumerate(corpus)],
                      StructType([StructField("i", IntegerType()), StructField("s", StringType())])).createOrReplaceTempView("c")
rows = {r.i: r for r in spark.sql("""
    SELECT i, unix_date(CAST(s AS DATE)) AS d, unix_micros(CAST(s AS TIMESTAMP)) AS ts,
           unix_micros(CAST(CAST(s AS TIMESTAMP_NTZ) AS TIMESTAMP)) AS ntz,
           CAST(CAST(s AS DATE) AS STRING) AS dt, CAST(CAST(s AS TIMESTAMP) AS STRING) AS tst,
           CAST(CAST(s AS TIMESTAMP_NTZ) AS STRING) AS ntzt FROM c""").collect()}
with open("spark_dates.jsonl", "w", encoding="utf-8") as f:
    for i, s in enumerate(corpus):
        r = rows[i]
        f.write(json.dumps({"s": s, "date": r.d, "ts": r.ts, "ntz": r.ntz, "date_text": r.dt, "ts_text": r.tst, "ntz_text": r.ntzt},
                           ensure_ascii=False) + "\n")

# The same casts under other session time zones.
zoned = set()
for y in [1, 1900, 1950, 1972, 1973, 1990, 2024, 9999]:
    for t in ["01-01 00:00:00", "06-15 12:34:56.123456", "12-31 23:59:59.999999"]:
        zoned.update([f"{y:04d}-{t}", f"{y:04d}-{t}Z", f"{y:04d}-{t}+05:30", f"{y:04d}-{t} Asia/Tokyo"])
zoned.update(["2024-06-15", "2024-06-15T12", "2024-06-15 12:34", "2024-06-15T12:34:56", "1970-01-01 00:00:00",
              "2024-06-15 12:34:56 UTC", "2024-06-15 12:34:56 GMT+8", "2024-06-15 12:34:56 PST", "0001-01-01 00:00:00 UTC",
              # America/New_York: the clocks skip 02:00-03:00 on 2024-03-10 and repeat 01:00-02:00 on 2024-11-03
              "2024-03-10 01:59:59", "2024-03-10 02:00:00", "2024-03-10 02:30:00", "2024-03-10 03:00:00",
              "2024-11-03 00:59:59", "2024-11-03 01:00:00", "2024-11-03 01:30:00", "2024-11-03 02:00:00",
              # Asia/Shanghai kept daylight saving time 1986-1991: 1986-05-04 02:00 skipped, 1986-09-14 01:00-02:00 twice
              "1986-05-04 01:59:59", "1986-05-04 02:30:00", "1986-05-04 03:00:00", "1986-09-14 00:59:59",
              "1986-09-14 01:30:00", "1986-09-14 02:00:00", "1991-04-14 02:30:00", "1991-09-15 01:30:00",
              # Shanghai's earlier rules (1940s) and local mean time (before 1901)
              "1945-06-01 12:00:00", "1900-01-01 00:00:00", "1901-01-01 00:00:00"])
zoned_corpus = sorted(zoned)
spark.createDataFrame([(i, s) for i, s in enumerate(zoned_corpus)],
                      StructType([StructField("i", IntegerType()), StructField("s", StringType())])).createOrReplaceTempView("z")
with open("spark_dates_zones.jsonl", "w", encoding="utf-8") as f:
    for zone in ["Asia/Shanghai", "America/New_York"]:
        spark.conf.set("spark.sql.session.timeZone", zone)
        zrows = {r.i: r.ts for r in spark.sql("SELECT i, unix_micros(CAST(s AS TIMESTAMP)) AS ts FROM z").collect()}
        for i, s in enumerate(zoned_corpus):
            f.write(json.dumps({"zone": zone, "s": s, "ts": zrows[i]}, ensure_ascii=False) + "\n")
print(spark.version, len(corpus), len(zoned_corpus))
