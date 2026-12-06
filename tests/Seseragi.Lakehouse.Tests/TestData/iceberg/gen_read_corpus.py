"""Iceberg READ corpus for the managed kernel (I0, 2026-11-29): tables written by Spark 4.1.1 + Iceberg 1.12 (Hadoop
catalog) and, where Spark SQL cannot, by the Iceberg Java API in the same JVM; the rows each case must read dumped by
Spark (session time zone UTC) as JSON lines.

Run: JAVA_HOME=$HOME/.local/jdk-21 ~/.cache/seseragi/iceberg-spark41-venv/bin/python -I gen_read_corpus.py

With ICE_FORMAT=avro (or orc) the same tables are made with Avro (ORC) data and delete files (write.format.default,
the Java API writing that format too) under <root>/avro (<root>/orc), with its own corpus.json; sections that only make
sense for Parquet (pyiceberg's tables, the Avro/ORC variants) are left out, plain files for add_files are in that format
(spark-avro for Avro), and three tables are added (mixed_v2: Parquet then Avro files, and ORC ones in the ORC corpus;
codecs_v2: every codec of the format; pqdel_<format>_v2: Parquet delete files on that format's data). The Parquet corpus
is not touched by such a run. ICE_ONLY=pqdel_avro_v2 (with ICE_FORMAT=avro) makes that table alone, its corpus.json
holding only it: its entry is merged into the corpus's by hand.

Out: ~/.cache/seseragi/iceberg-ref/read-corpus/{warehouse/db/<table>, expected/<table>/<case>.jsonl, corpus.json,
gen.log}. corpus.json: per table its format version, writer, notes and cases {name, read: {kind: current | snapshot |
timestamp | branch | tag, value}, rows, file}. A step that fails is recorded (FAILED in the log and corpus.json) and the
rest goes on.
"""
import json, os, shutil, time, traceback
from pyspark.sql import SparkSession

HOME = os.path.expanduser("~")
# A neutral root: the paths in the metadata are absolute, and the tests map this prefix to their TestData folder.
FMT = os.environ.get("ICE_FORMAT", "parquet")
assert FMT in ("parquet", "avro", "orc"), FMT
OUT = os.environ.get("ICE_CORPUS_ROOT", "/tmp/iceberg-corpus") + ("" if FMT == "parquet" else "/" + FMT)
WH = os.path.join(OUT, "warehouse")
EXP = os.path.join(OUT, "expected")
for sub in ("warehouse", "expected", "plain-parquet", "hive-parquet", "corpus.json"):  # pyiceberg/ is the other script's
    path = os.path.join(OUT, sub)
    shutil.rmtree(path, ignore_errors=True) if os.path.isdir(path) else (os.remove(path) if os.path.exists(path) else None)
os.makedirs(EXP)

spark = (SparkSession.builder.master("local[2]")
    .appName("iceberg-read-corpus")
    .config("spark.ui.enabled", "false")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.jars.packages", "org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0"
            + (",org.apache.spark:spark-avro_2.13:4.1.1" if FMT == "avro" else ""))
    .config("spark.jars.ivy", os.path.join(HOME, ".ivy2.5.2"))
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.local.type", "hadoop")
    .config("spark.sql.catalog.local.warehouse", WH)
    # Tables changed through the Java API must be read as they are now, not as Spark's catalog cached them.
    .config("spark.sql.catalog.local.cache-enabled", "false")
    .getOrCreate())
# Run with SPARK_USER=corpus HADOOP_USER_NAME=corpus: Spark writes its user as each table's "owner" property.
spark.sparkContext.setLogLevel("WARN")
jvm = spark._jvm
gateway = spark.sparkContext._gateway
print("SPARK_VERSION", spark.version)

corpus = {"spark": spark.version, "iceberg": "1.12.0", "format": FMT, "generated": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "tables": {}}
failures = []


def sql(q):
    return spark.sql(q)


def step(label, fn):
    try:
        fn()
        print("OK", label)
        return True
    except Exception as e:
        msg = str(e).splitlines()[0][:400]
        print("FAILED", label, "::", msg)
        failures.append({"step": label, "error": msg})
        traceback.print_exc(limit=1)
        return False


def table(name, version, notes, writer="spark"):
    corpus["tables"][name] = {"format_version": version, "writer": writer, "notes": notes, "cases": []}
    os.makedirs(os.path.join(EXP, name), exist_ok=True)


# Spark's JSON writes timestamps to the millisecond by default: microseconds asked for (Iceberg's precision).
JSON_OPTIONS = {"timestampFormat": "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX", "timestampNTZFormat": "yyyy-MM-dd'T'HH:mm:ss.SSSSSS"}


def json_rows(df, order):
    from pyspark.sql import functions as F
    ordered = df.orderBy(*[c.strip() for c in order.split(",")])
    return [r[0] for r in ordered.select(F.to_json(F.struct(*[F.col(f"`{c}`") for c in df.columns]), JSON_OPTIONS)).collect()]


def dump_df(name, case, df, read=None, order="id"):
    rows = json_rows(df, order)
    path = os.path.join(EXP, name, f"{case}.jsonl")
    with open(path, "w") as f:
        for r in rows:
            f.write(r + "\n")
    corpus["tables"][name]["cases"].append({"name": case, "read": {"kind": read[0], "value": read[1]} if read else {"kind": "current"},
                                            "rows": len(rows), "file": os.path.relpath(path, OUT), "columns": df.columns})


def dump(name, case, read=None, order="id"):
    """The rows of a read of local.db.<name> (read: None = current, or (kind, value)) as JSON lines, ordered."""
    # Spark 4.1 + Iceberg 1.12 dropped the snapshot-id / as-of-timestamp / tag read options: SQL time travel.
    t = f"local.db.{name}"
    if read is None:
        df = spark.table(t)
    else:
        kind, value = read
        if kind == "timestamp":
            clause = "TIMESTAMP AS OF '" + time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(value // 1000)) + f".{value % 1000:03d}'"
        else:
            clause = f"VERSION AS OF {value}" if kind == "snapshot" else f"VERSION AS OF '{value}'"
        df = sql(f"SELECT * FROM {t} {clause}")
    rows = json_rows(df, order)
    path = os.path.join(EXP, name, f"{case}.jsonl")
    with open(path, "w") as f:
        for r in rows:
            f.write(r + "\n")
    corpus["tables"][name]["cases"].append({"name": case, "read": {"kind": read[0], "value": read[1]} if read else {"kind": "current"},
                                            "rows": len(rows), "file": os.path.relpath(path, OUT), "columns": df.columns})


def snapshots(name):
    return [(r["snapshot_id"], int(r["committed_at"].timestamp() * 1000)) for r in
            sql(f"SELECT snapshot_id, committed_at FROM local.db.{name}.snapshots ORDER BY committed_at").collect()]


def hadoop_catalog():
    return jvm.org.apache.iceberg.hadoop.HadoopCatalog(spark._jsc.hadoopConfiguration(), WH)


def load(name):
    return hadoop_catalog().loadTable(jvm.org.apache.iceberg.catalog.TableIdentifier.parse(f"db.{name}"))


def writer_factory_builder(t):
    return getattr(jvm.org.apache.iceberg.data, "GenericFileWriterFactory$Builder")(t)


def props(v, extra=""):
    if FMT != "parquet":
        extra = f"'write.format.default'='{FMT}'" + (", " + extra if extra else "")
    return f"TBLPROPERTIES ('format-version'='{v}'{', ' + extra if extra else ''})"


# The format the Java API writes data and delete files in.
JFMT = jvm.org.apache.iceberg.FileFormat.valueOf(FMT.upper())


def write_eq_delete(name, columns, groups, fmt=None):
    """Equality-delete files committed in one row delta: groups of (spec id, partition values tuple or None, rows); in
    the corpus's format unless <fmt> (a Java FileFormat) is given."""
    fmt = fmt or JFMT
    tbl = load(name)
    schema = tbl.schema()
    ids = gateway.new_array(jvm.int, len(columns))
    for j, c in enumerate(columns):
        ids[j] = schema.findField(c).fieldId()
    cols = jvm.java.util.ArrayList()
    for c in columns:
        cols.add(c)
    del_schema = schema.select(cols)
    factory = (writer_factory_builder(tbl).deleteFileFormat(fmt)
               .equalityFieldIds(ids).equalityDeleteRowSchema(del_schema).build())
    files = jvm.org.apache.iceberg.io.OutputFileFactory.builderFor(tbl, 1, int(time.time() * 1000) % 100000).format(fmt).build()
    delta = tbl.newRowDelta()
    for spec_id, values, rows in groups:
        spec = tbl.specs().get(jvm.java.lang.Integer(spec_id))
        if values is None:
            part = None
            w = factory.newEqualityDeleteWriter(files.newOutputFile(), spec, None)
        else:
            part = jvm.org.apache.iceberg.data.GenericRecord.create(spec.partitionType())
            for j, v in enumerate(values):
                part.set(j, jvm.java.lang.Integer(v))
            w = factory.newEqualityDeleteWriter(files.newOutputFile(spec, part), spec, part)
        for row in rows:
            r = jvm.org.apache.iceberg.data.GenericRecord.create(del_schema)
            for c in columns:
                value = row[c]
                r.setField(c, None if value is None else (jvm.java.lang.Integer(value) if isinstance(value, int) else value))
            w.write(r)
        w.close()
        delta.addDeletes(w.toDeleteFile())
    delta.commit()


def bucket(value, n):
    return (jvm.org.apache.iceberg.util.BucketUtil.hash(value) & 0x7FFFFFFF) % n


def finish():
    """Hadoop's checksum files left out (not part of a table); corpus.json written; Spark stopped."""
    for dirpath, _, filenames in os.walk(OUT):
        for fn in filenames:
            if fn.endswith(".crc"):
                os.remove(os.path.join(dirpath, fn))
    corpus["root"] = OUT
    with open(os.path.join(OUT, "corpus.json"), "w") as f:
        corpus["failures"] = failures
        json.dump(corpus, f, indent=1)
    print("TABLES", len(corpus["tables"]), "FAILURES", len(failures))
    for x in failures:
        print("  ", x["step"], "::", x["error"][:200])
    spark.stop()


def parquet_deletes_on_other():
    """Avro (ORC) corpus: Avro (ORC) data files with PARQUET delete files (write.delete.format.default=parquet):
    position deletes from a merge-on-read DELETE and UPDATE, equality deletes (Java API) written as Parquet; the formats
    are checked."""
    name = f"pqdel_{FMT}_v2"
    table(name, 2, f"write.format.default={FMT}, write.delete.format.default=parquet, merge-on-read, bucket(2, id): rows "
                   f"0-199 in {FMT} files; DELETE id % 10 = 3 and UPDATE id 150 (Parquet position deletes); equality "
                   "deletes id = 77 and s = 's42' (Java API, Parquet)", writer="spark+java")
    def deletes():
        t = f"local.db.{name}"
        m = ("'write.delete.mode'='merge-on-read', 'write.update.mode'='merge-on-read', "
             "'write.delete.format.default'='parquet'")
        sql(f"CREATE TABLE {t} (id int, s string, k int) USING iceberg PARTITIONED BY (bucket(2, id)) {props(2, m)}")
        spark.range(0, 200).selectExpr("cast(id AS int) AS id", "concat('s', id) AS s", "cast(id % 5 AS int) AS k") \
            .coalesce(1).writeTo(t).append()
        sql(f"DELETE FROM {t} WHERE id % 10 = 3")
        sql(f"UPDATE {t} SET s = 'updated' WHERE id = 150")
        parquet = jvm.org.apache.iceberg.FileFormat.PARQUET
        write_eq_delete(name, ["id"], [(0, (bucket(77, 2),), [{"id": 77}])], parquet)
        write_eq_delete(name, ["s"], [(0, (b,), [{"s": "s42"}]) for b in (0, 1)], parquet)
        # The formats this table is for: Avro (ORC) data, Parquet deletes (position and equality).
        data = {r[0] for r in sql(f"SELECT DISTINCT file_format FROM {t}.data_files").collect()}
        dels = {(r[0], r[1]) for r in sql(f"SELECT DISTINCT content, file_format FROM {t}.delete_files").collect()}
        assert data == {FMT.upper()}, data
        assert dels == {(1, "PARQUET"), (2, "PARQUET")}, dels
    if step(f"{name} deletes", deletes):
        step(f"{name} dump", lambda: dump(name, "current"))
        for i, (sid, _) in enumerate(snapshots(name)):
            step(f"{name} dump snapshot {i}", lambda: dump(name, f"snapshot_{i}", ("snapshot", sid)))


# ICE_ONLY=pqdel_avro_v2 (with ICE_FORMAT=avro): that table alone, its corpus.json holding only it (merged by hand into
# the corpus: the other tables are not made again).
ONLY = os.environ.get("ICE_ONLY")
if ONLY:
    assert FMT == "avro" and ONLY == "pqdel_avro_v2", (FMT, ONLY)
    parquet_deletes_on_other()
    finish()
    raise SystemExit(0)


# ----------------------------------------------------------------------------------------------------------------
# 1. Types: every primitive Spark writes, nested types, nulls, NaN, -0.0, extremes.
# ----------------------------------------------------------------------------------------------------------------
TYPE_COLS = ("id int, b boolean, i int, l bigint, f float, d double, dec9 decimal(9,2), dec18 decimal(18,4), "
             "dec38 decimal(38,10), dt date, ts timestamp, tsntz timestamp_ntz, s string, bin binary, "
             "st struct<x:int, y:struct<z:string>>, arr array<int>, arrst array<struct<p:int, q:string>>, "
             "m map<string, int>, mst map<int, struct<v:double>>")
TYPE_ROWS = """
 (1, true, 2147483647, 9223372036854775807, CAST(1.5 AS float), 1.25, 1234567.89, 12345678901234.5678,
  CAST('1234567890123456789012345678.0123456789' AS decimal(38,10)), DATE'2024-02-29', TIMESTAMP'2024-02-29 12:34:56.123456',
  TIMESTAMP_NTZ'2024-02-29 12:34:56.123456', 'héllo ✓', X'00FF10', named_struct('x', 1, 'y', named_struct('z', 'zz')),
  array(1, 2, NULL), array(named_struct('p', 1, 'q', 'a')), map('a', 1, 'b', NULL), map(1, named_struct('v', 0.5))),
 (2, false, -2147483648, -9223372036854775808, CAST('NaN' AS float), CAST('NaN' AS double), -1234567.89, -0.0001,
  CAST('-0.0000000001' AS decimal(38,10)), DATE'1970-01-01', TIMESTAMP'1970-01-01 00:00:00', TIMESTAMP_NTZ'1969-12-31 23:59:59.999999',
  '', X'', named_struct('x', NULL, 'y', NULL), array(), array(), map(), map()),
 (3, NULL, NULL, NULL, CAST(-0.0 AS float), CAST('-Infinity' AS double), NULL, NULL, NULL, DATE'0001-01-01',
  TIMESTAMP'1900-01-01 00:00:00', TIMESTAMP_NTZ'9999-12-31 23:59:59.999999', NULL, NULL, NULL, NULL, NULL, NULL, NULL),
 (4, true, 0, 0, CAST('Infinity' AS float), -0.0, 0.00, 0.0000, 0, DATE'9999-12-31', TIMESTAMP'2262-04-11 23:47:16.854775',
  TIMESTAMP_NTZ'2000-01-01 00:00:00', 'line\\nbreak', X'DEADBEEF', named_struct('x', 4, 'y', named_struct('z', NULL)),
  array(NULL), array(NULL, named_struct('p', NULL, 'q', NULL)), map('k', 4), map(4, NULL))
"""
for v in (1, 2, 3):
    name = f"types_v{v}"
    table(name, v, "every Spark primitive + nested; NaN, -0.0, +-Infinity, extremes, empty and null nested values")
    if step(f"{name} create+insert", lambda: (sql(f"CREATE TABLE local.db.{name} ({TYPE_COLS}) USING iceberg {props(v)}"),
                                              sql(f"INSERT INTO local.db.{name} VALUES {TYPE_ROWS}"))):
        step(f"{name} dump", lambda: dump(name, "current"))


def java_types_table(v):
    """uuid, fixed(5), time: types Spark SQL cannot create, made and written through the Java API (generic records)."""
    name = f"jtypes_v{v}"
    table(name, v, "uuid, fixed(5), time(us) through the Java API; expected dumped with IcebergGenerics (Spark cannot "
                   "SELECT uuid)", writer="java")
    types = jvm.org.apache.iceberg.types.Types
    fields = jvm.java.util.ArrayList()
    fields.add(types.NestedField.required(1, "id", types.IntegerType.get()))
    fields.add(types.NestedField.optional(2, "u", types.UUIDType.get()))
    fields.add(types.NestedField.optional(3, "fx", types.FixedType.ofLength(5)))
    fields.add(types.NestedField.optional(4, "t", types.TimeType.get()))
    schema = jvm.org.apache.iceberg.Schema(fields)
    p = jvm.java.util.HashMap()
    p.put("format-version", str(v))
    if FMT != "parquet":
        p.put("write.format.default", FMT)
    t = hadoop_catalog().createTable(jvm.org.apache.iceberg.catalog.TableIdentifier.parse(f"db.{name}"), schema,
                                     jvm.org.apache.iceberg.PartitionSpec.unpartitioned(), p)
    files = jvm.org.apache.iceberg.io.OutputFileFactory.builderFor(t, 1, 1).format(JFMT).build()
    factory = writer_factory_builder(t).dataFileFormat(JFMT).build()
    writer = factory.newDataWriter(files.newOutputFile(), t.spec(), None)
    rows = [(1, "00112233-4455-6677-8899-aabbccddeeff", bytes([1, 2, 3, 4, 5]), 0),
            (2, None, None, None),
            (3, "ffffffff-ffff-ffff-ffff-ffffffffffff", bytes([255, 0, 255, 0, 255]), 86399999999)]
    for i, u, fx, tm in rows:
        r = jvm.org.apache.iceberg.data.GenericRecord.create(schema)
        r.setField("id", jvm.java.lang.Integer(i))
        r.setField("u", jvm.java.util.UUID.fromString(u) if u else None)
        r.setField("fx", bytearray(fx) if fx else None)
        r.setField("t", jvm.java.time.LocalTime.ofNanoOfDay(tm * 1000) if tm is not None else None)
        writer.write(r)
    writer.close()
    t.newAppend().appendFile(writer.toDataFile()).commit()
    # Expected rows read back by the Java generic reader (independent of Spark).
    path = os.path.join(EXP, name, "current.jsonl")
    out = []
    it = jvm.org.apache.iceberg.data.IcebergGenerics.read(load(name)).build().iterator()
    while it.hasNext():
        r = it.next()
        fx = r.getField("fx")
        out.append({"id": r.getField("id"), "u": None if r.getField("u") is None else r.getField("u").toString(),
                    "fx": None if fx is None else bytes(fx).hex(), "t": None if r.getField("t") is None else r.getField("t").toString()})
    out.sort(key=lambda x: x["id"])
    with open(path, "w") as f:
        for r in out:
            f.write(json.dumps(r) + "\n")
    corpus["tables"][name]["cases"].append({"name": "current", "read": {"kind": "current"}, "rows": len(out),
                                            "file": os.path.relpath(path, OUT), "columns": ["id", "u", "fx", "t"],
                                            "encoding": "u = uuid text, fx = hex, t = java LocalTime text"})


for v in (1, 2, 3):
    step(f"jtypes_v{v}", lambda: java_types_table(v))

# ----------------------------------------------------------------------------------------------------------------
# 2. Partition transforms (one spec each, many in one table), and a larger table for pruning.
# ----------------------------------------------------------------------------------------------------------------
TR_COLS = "id int, l bigint, s string, dec decimal(12,3), dt date, ts timestamp, tsntz timestamp_ntz, bin binary"
def tr_rows(n):
    rows = []
    for i in range(n):
        rows.append(f"({i}, {i * 1000003 - 5000000}, 'name-{i % 37:03d}', CAST({i * 7.125 - 300} AS decimal(12,3)), "
                    f"date_add(DATE'2023-12-25', {i * 3}), TIMESTAMP'2024-01-01 00:00:00' + make_interval(0, 0, 0, 0, {i * 5}, 0, 0), "
                    f"TIMESTAMP_NTZ'2024-01-01 00:00:00' + make_interval(0, 0, 0, {i}, 0, 0, 0), "
                    f"{'NULL' if i % 11 == 0 else f'X{chr(39)}{i:04X}{chr(39)}'})")
    return ", ".join(rows)

TRANSFORMS = {
    "identity": "identity(s), identity(dt)",
    "bucket": "bucket(4, id), bucket(3, l), bucket(5, s), bucket(2, dec), bucket(3, dt), bucket(2, ts), bucket(2, bin)",
    "truncate": "truncate(10, id), truncate(1000, l), truncate(6, s), truncate(50, dec), truncate(2, bin)",
    "time": "years(dt), months(ts), days(tsntz)",
    "hours": "hours(ts)",
}
for v in (1, 2):
    for tname, spec in TRANSFORMS.items():
        name = f"part_{tname}_v{v}"
        table(name, v, f"PARTITIONED BY ({spec}); 60 rows; bin null every 11th row")
        if step(f"{name} create+insert", lambda: (sql(f"CREATE TABLE local.db.{name} ({TR_COLS}) USING iceberg PARTITIONED BY ({spec}) {props(v)}"),
                                                  sql(f"INSERT INTO local.db.{name} VALUES {tr_rows(60)}"))):
            step(f"{name} dump", lambda: dump(name, "current"))
# void (v1 drop partition field leaves void; v2 removes it): partition evolution below covers it.

name = "big_v2"
table(name, 2, "200k rows, days(ts) partitions, sorted by id within files, 4 inserts, metrics full on id/s; for "
               "file/row-group pruning")
def big():
    sql(f"CREATE TABLE local.db.{name} (id bigint, s string, x double, ts timestamp) USING iceberg PARTITIONED BY (days(ts)) "
        f"{props(2, chr(39) + 'write.metadata.metrics.column.s' + chr(39) + '=' + chr(39) + 'full' + chr(39) + ', ' + chr(39) + 'write.parquet.row-group-size-bytes' + chr(39) + '=' + chr(39) + '262144' + chr(39))}")
    sql(f"ALTER TABLE local.db.{name} WRITE ORDERED BY id")
    for k in range(4):
        spark.range(k * 50000, (k + 1) * 50000).selectExpr(
            "id", "concat('s', lpad(cast(id % 1000 as string), 4, '0')) AS s", "cast(id AS double) / 7 AS x",
            "TIMESTAMP'2024-03-01 00:00:00' + make_interval(0, 0, 0, 0, cast(id / 5000 AS int), 0, 0) AS ts"
        ).writeTo(f"local.db.{name}").append()
def big_summary():
    df = spark.table(f"local.db.{name}").selectExpr(
        "count(*) AS count", "sum(id) AS sum_id", "min(id) AS min_id", "max(id) AS max_id", "count(DISTINCT s) AS distinct_s",
        "cast(sum(x) AS decimal(38,6)) AS sum_x", "min(ts) AS min_ts", "max(ts) AS max_ts",
        "sum(CASE WHEN id BETWEEN 1000 AND 1999 THEN 1 ELSE 0 END) AS count_id_1000s",
        "sum(CASE WHEN ts >= TIMESTAMP'2024-03-02 00:00:00' THEN 1 ELSE 0 END) AS count_ts_from_mar2")
    dump_df(name, "summary", df, order="count")
    corpus["tables"][name]["cases"][-1]["summary"] = True
if step(f"{name} create+insert", big):
    step(f"{name} dump", big_summary)

# ----------------------------------------------------------------------------------------------------------------
# 3. Schema and partition evolution.
# ----------------------------------------------------------------------------------------------------------------
for v in (1, 2):
    name = f"evolve_v{v}"
    table(name, v, "insert after each change: add column, rename column, rename nested field, widen int->bigint, "
                   "float->double, decimal(9,2)->(18,2), move column first, drop column, re-add a column under the "
                   "dropped name (new id: old values must not show), partition spec 0 -> identity(cat) -> + "
                   "bucket(4, id) -> drop identity(cat) (v1: void)")
    def evolve():
        t = f"local.db.{name}"
        sql(f"CREATE TABLE {t} (id int, cat string, f float, dec decimal(9,2), st struct<a:int, b:string>, gone string) USING iceberg {props(v)}")
        sql(f"INSERT INTO {t} VALUES (1, 'x', 1.5, 1.25, named_struct('a', 1, 'b', 'b1'), 'old1')")
        sql(f"ALTER TABLE {t} ADD COLUMN added bigint")
        sql(f"INSERT INTO {t} VALUES (2, 'y', 2.5, 2.25, named_struct('a', 2, 'b', 'b2'), 'old2', 20)")
        sql(f"ALTER TABLE {t} RENAME COLUMN cat TO category")
        sql(f"ALTER TABLE {t} RENAME COLUMN st.b TO bee")
        sql(f"ALTER TABLE {t} ALTER COLUMN id TYPE bigint")
        sql(f"ALTER TABLE {t} ALTER COLUMN f TYPE double")
        sql(f"ALTER TABLE {t} ALTER COLUMN dec TYPE decimal(18,2)")
        sql(f"ALTER TABLE {t} ADD PARTITION FIELD category")
        sql(f"INSERT INTO {t} VALUES (3000000000, 'z', 3.5, 1234567890123.25, named_struct('a', 3, 'bee', 'b3'), 'old3', 30)")
        sql(f"ALTER TABLE {t} ALTER COLUMN added FIRST")
        sql(f"ALTER TABLE {t} DROP COLUMN gone")
        sql(f"ALTER TABLE {t} ADD PARTITION FIELD bucket(4, id)")
        sql(f"INSERT INTO {t} VALUES (40, 4, 'x', 4.5, 4.25, named_struct('a', 4, 'bee', 'b4'))")
        sql(f"ALTER TABLE {t} ADD COLUMN gone string")
        sql(f"ALTER TABLE {t} DROP PARTITION FIELD category")
        sql(f"INSERT INTO {t} VALUES (50, 5, 'w', 5.5, 5.25, named_struct('a', 5, 'bee', 'b5'), 'new5')")
    if step(f"{name} evolve", evolve):
        step(f"{name} dump", lambda: dump(name, "current"))
        for i, (sid, _) in enumerate(snapshots(name)):
            step(f"{name} dump snapshot {i}", lambda: dump(name, f"snapshot_{i}", ("snapshot", sid)))

# ----------------------------------------------------------------------------------------------------------------
# 4. Deletes: v2 position deletes (MoR), v2 copy-on-write, v3 deletion vectors, equality deletes (Java API).
# ----------------------------------------------------------------------------------------------------------------
for v, mode in ((2, "merge-on-read"), (2, "copy-on-write"), (3, "merge-on-read")):
    name = f"del_{'mor' if mode == 'merge-on-read' else 'cow'}_v{v}"
    table(name, v, f"{mode}: DELETE, UPDATE, MERGE, second DELETE in the same files (v3: DV merged); partitioned by "
                   f"bucket(2, id); every snapshot dumped")
    def deletes():
        t = f"local.db.{name}"
        m = f"'write.delete.mode'='{mode}', 'write.update.mode'='{mode}', 'write.merge.mode'='{mode}'"
        sql(f"CREATE TABLE {t} (id int, s string, n int) USING iceberg PARTITIONED BY (bucket(2, id)) {props(v, m)}")
        spark.range(0, 1000).selectExpr("cast(id AS int) AS id", "concat('s', id) AS s", "cast(id % 10 AS int) AS n") \
            .coalesce(1).writeTo(t).append()
        sql(f"DELETE FROM {t} WHERE n = 3")
        sql(f"UPDATE {t} SET s = 'updated' WHERE n = 4")
        sql(f"MERGE INTO {t} d USING (SELECT 5 AS id UNION ALL SELECT 2000) u ON d.id = u.id "
            f"WHEN MATCHED THEN DELETE WHEN NOT MATCHED THEN INSERT (id, s, n) VALUES (u.id, 'merged', 0)")
        sql(f"DELETE FROM {t} WHERE id % 97 = 0")
    if step(f"{name} deletes", deletes):
        step(f"{name} dump", lambda: dump(name, "current"))
        for i, (sid, _) in enumerate(snapshots(name)):
            step(f"{name} dump snapshot {i}", lambda: dump(name, f"snapshot_{i}", ("snapshot", sid)))


def equality_deletes(name, partitioned):
    """Rows 1..10 (k = id % 3, partition identity(k) when partitioned); then equality deletes written by the Java API:
    on id = 2; on (s, k) = ('s5', 2); on s IS NULL (null keys match nulls); then id 2 inserted again AFTER its delete
    (a later sequence number: it stays)."""
    t = f"local.db.{name}"
    spec = "PARTITIONED BY (k)" if partitioned else ""
    sql(f"CREATE TABLE {t} (id int, s string, k int) USING iceberg {spec} {props(2)}")
    sql(f"INSERT INTO {t} VALUES " + ", ".join(f"({i}, {'NULL' if i == 7 else repr('s' + str(i))}, {i % 3})" for i in range(1, 11)))
    tbl = load(name)
    schema = tbl.schema()

    def write_delete(columns, rows):
        ids = gateway.new_array(jvm.int, len(columns))
        for j, c in enumerate(columns):
            ids[j] = schema.findField(c).fieldId()
        cols = jvm.java.util.ArrayList()
        for c in columns:
            cols.add(c)
        del_schema = schema.select(cols)
        factory = (writer_factory_builder(tbl)
                   .deleteFileFormat(JFMT)
                   .equalityFieldIds(ids).equalityDeleteRowSchema(del_schema).build())
        files = jvm.org.apache.iceberg.io.OutputFileFactory.builderFor(tbl, 1, int(time.time() * 1000) % 100000).format(JFMT).build()
        delta = tbl.newRowDelta()
        groups = {}
        for row in rows:
            groups.setdefault(row.get("k") if partitioned else None, []).append(row)
        for k, group in groups.items():
            if partitioned:
                part = jvm.org.apache.iceberg.data.GenericRecord.create(tbl.spec().partitionType())
                part.set(0, jvm.java.lang.Integer(k))
                out = files.newOutputFile(tbl.spec(), part)
                w = factory.newEqualityDeleteWriter(out, tbl.spec(), part)
            else:
                w = factory.newEqualityDeleteWriter(files.newOutputFile(), tbl.spec(), None)
            for row in group:
                r = jvm.org.apache.iceberg.data.GenericRecord.create(del_schema)
                for c in columns:
                    value = row[c]
                    r.setField(c, None if value is None else (jvm.java.lang.Integer(value) if isinstance(value, int) else value))
                w.write(r)
            w.close()
            delta.addDeletes(w.toDeleteFile())
        delta.commit()
        tbl.refresh()

    write_delete(["id"], [{"id": 2, "k": 2}])
    write_delete(["s", "k"], [{"s": "s5", "k": 2}])
    write_delete(["s"] + (["k"] if partitioned else []), [{"s": None, "k": 1}])
    sql(f"INSERT INTO {t} VALUES (2, 's2-again', 2)")


for name, partitioned in (("eqdel_v2", False), ("eqdel_part_v2", True)):
    table(name, 2, "equality deletes (Java API GenericFileWriterFactory): id = 2; (s, k) = ('s5', 2); s IS NULL"
                   + (" with k" if partitioned else "") + "; then id 2 re-inserted after its delete (stays)"
                   + ("; partitioned by identity(k), deletes per partition" if partitioned else ""), writer="spark+java")
    if step(f"{name} equality deletes", lambda: equality_deletes(name, partitioned)):
        step(f"{name} dump", lambda: dump(name, "current", order="id, s"))
        for i, (sid, _) in enumerate(snapshots(name)):
            step(f"{name} dump snapshot {i}", lambda: dump(name, f"snapshot_{i}", ("snapshot", sid), order="id, s"))


name = "del_evolved_v2"
table(name, 2, "merge-on-read; bucket(2, id) for rows 0-99 (spec 0), then + identity(n) for rows 100-199 (spec 1); "
               "DELETE id % 10 = 3 (position deletes in files of both specs); equality deletes under spec 0 on id = 5 "
               "(its spec-0 partition: deletes it) and id = 105 (written in spec-0 partition bucket(2, 105): row 105 "
               "lives in a spec-1 file, so it stays)", writer="spark+java")
def evolved():
    t = f"local.db.{name}"
    m = "'write.delete.mode'='merge-on-read', 'write.update.mode'='merge-on-read'"
    sql(f"CREATE TABLE {t} (id int, s string, n int) USING iceberg PARTITIONED BY (bucket(2, id)) {props(2, m)}")
    spark.range(0, 100).selectExpr("cast(id AS int) AS id", "concat('s', id) AS s", "cast(id % 4 AS int) AS n").coalesce(1).writeTo(t).append()
    sql(f"ALTER TABLE {t} ADD PARTITION FIELD n")
    spark.range(100, 200).selectExpr("cast(id AS int) AS id", "concat('s', id) AS s", "cast(id % 4 AS int) AS n").coalesce(1).writeTo(t).append()
    sql(f"DELETE FROM {t} WHERE id % 10 = 3")
    write_eq_delete(name, ["id"], [(0, (bucket(5, 2),), [{"id": 5}]), (0, (bucket(105, 2),), [{"id": 105}])])
if step(f"{name} evolved deletes", evolved):
    step(f"{name} dump", lambda: dump(name, "current"))
    for i, (sid, _) in enumerate(snapshots(name)):
        step(f"{name} dump snapshot {i}", lambda: dump(name, f"snapshot_{i}", ("snapshot", sid)))

name = "addfiles_part_v2"
table(name, 2, "Hive-partitioned plain Parquet (p only in the paths, not in the files) added with add_files into a "
               "table PARTITIONED BY (p): the identity partition value fills the column; then an Iceberg insert")
def addfiles_part():
    src = os.path.join(OUT, "hive-parquet")
    spark.conf.set("spark.sql.parquet.outputTimestampType", "INT96")
    spark.range(0, 30).selectExpr("cast(id AS int) AS id", "concat('h', id) AS s", "cast(id % 3 AS int) AS p",
                                  "TIMESTAMP'1999-12-31 23:59:59.999999' + make_interval(0, 0, 0, 0, cast(id AS int), 0, 0) AS ts").write.partitionBy("p").format(FMT).save(src)
    t = f"local.db.{name}"
    sql(f"CREATE TABLE {t} (id int, s string, p int, ts timestamp) USING iceberg PARTITIONED BY (p) {props(2)}")
    sql(f"CALL local.system.add_files(table => 'db.{name}', source_table => '`{FMT}`.`{src}`')")
    sql(f"INSERT INTO {t} VALUES (100, 'iceberg', 1, TIMESTAMP'2024-06-01 00:00:00')")
if step(f"{name} add_files", addfiles_part):
    step(f"{name} dump", lambda: dump(name, "current"))

# pyiceberg's tables (gen_read_corpus_py.py ran first): rows read by Spark from their metadata files.
py_tables = os.path.join(OUT, "pyiceberg", "tables.json")
if FMT != "parquet":
    pass  # pyiceberg 0.12 writes Parquet data files only
elif os.path.exists(py_tables):
    for t in json.load(open(py_tables)):
        name = t["name"]
        table(name, t["format_version"], "pyiceberg 0.12 (SQL catalog): " + t["notes"], writer="pyiceberg")
        corpus["tables"][name]["metadata_location"] = os.path.relpath(t["metadata_location"].removeprefix("file://"), OUT)
        step(f"{name} dump", lambda: dump_df(name, "current", spark.read.format("iceberg").load(t["metadata_location"])))
else:
    failures.append({"step": "pyiceberg tables", "error": "run gen_read_corpus_py.py first"})

# ----------------------------------------------------------------------------------------------------------------
# 5. Snapshots, time travel, branches and tags.
# ----------------------------------------------------------------------------------------------------------------
name = "travel_v2"
table(name, 2, "appends, an INSERT OVERWRITE, tag t1 at snapshot 2, branch b1 from snapshot 2 with its own appends "
               "and a delete, then main's schema gains a column (extra); dumps per snapshot id, per timestamp (between "
               "commits), per branch (VERSION AS OF 'b1' and the branch_b1 identifier) and tag")
def travel():
    t = f"local.db.{name}"
    sql(f"CREATE TABLE {t} (id int, s string) USING iceberg {props(2)}")
    sql(f"INSERT INTO {t} VALUES (1, 'a'), (2, 'b')")
    time.sleep(1.1)
    sql(f"INSERT INTO {t} VALUES (3, 'c')")
    time.sleep(1.1)
    sql(f"ALTER TABLE {t} CREATE TAG t1")
    sql(f"ALTER TABLE {t} CREATE BRANCH b1")
    sql(f"INSERT INTO {t}.branch_b1 VALUES (100, 'branch')")
    sql(f"DELETE FROM {t}.branch_b1 WHERE id = 1")
    time.sleep(1.1)
    sql(f"INSERT OVERWRITE {t} VALUES (4, 'd')")
    time.sleep(1.1)
    sql(f"INSERT INTO {t} VALUES (5, 'e')")
    time.sleep(1.1)
    # main's schema changes after the branch and the tag were cut: which schema reads them?
    sql(f"ALTER TABLE {t} ADD COLUMN extra string")
    sql(f"INSERT INTO {t} VALUES (6, 'f', 'x')")
if step(f"{name} travel", travel):
    step(f"{name} dump", lambda: dump(name, "current"))
    snaps = snapshots(name)
    for i, (sid, at) in enumerate(snaps):
        step(f"{name} dump snapshot {i}", lambda: dump(name, f"snapshot_{i}", ("snapshot", sid)))
        step(f"{name} dump timestamp {i}", lambda: dump(name, f"timestamp_{i}", ("timestamp", at + 500)))
    step(f"{name} dump branch", lambda: dump(name, "branch_b1", ("branch", "b1")))
    step(f"{name} dump branch identifier", lambda: dump_df(name, "branch_b1_identifier", sql(f"SELECT * FROM local.db.{name}.branch_b1"), ("branch", "b1")))
    step(f"{name} dump tag", lambda: dump(name, "tag_t1", ("tag", "t1")))
    corpus["tables"][name]["snapshots"] = [{"id": s, "committed_at_ms": a} for s, a in snaps]

# ----------------------------------------------------------------------------------------------------------------
# 6. Files without field ids: plain Parquet added with add_files (the table gets schema.name-mapping.default).
# ----------------------------------------------------------------------------------------------------------------
name = "namemap_v2"
table(name, 2, "Spark plain Parquet files (no field ids) added with CALL system.add_files; then an Iceberg insert "
               "and a column rename (the mapping keeps the old name)")
def namemap():
    src = os.path.join(OUT, "plain-parquet")
    spark.conf.set("spark.sql.parquet.outputTimestampType", "INT96")  # Spark's default for plain Parquet, set explicitly
    spark.range(0, 20).selectExpr("cast(id AS int) AS id", "concat('p', id) AS s",
                                  "named_struct('x', cast(id AS int), 'y', 'yy') AS st",
                                  "TIMESTAMP'2024-01-01 12:00:00.123456' + make_interval(0, 0, 0, cast(id AS int), 0, 0, 0) AS ts").repartition(2).write.format(FMT).save(src)
    t = f"local.db.{name}"
    sql(f"CREATE TABLE {t} (id int, s string, st struct<x:int, y:string>, ts timestamp) USING iceberg {props(2)}")
    sql(f"CALL local.system.add_files(table => 'db.{name}', source_table => '`{FMT}`.`{src}`')")
    sql(f"INSERT INTO {t} VALUES (100, 'iceberg', named_struct('x', 100, 'y', 'z'), TIMESTAMP'2024-06-01 00:00:00')")
    sql(f"ALTER TABLE {t} RENAME COLUMN s TO name")
    corpus["tables"][name]["properties"] = {r["key"]: r["value"] for r in sql(f"SHOW TBLPROPERTIES {t}").collect()}
if step(f"{name} add_files", namemap):
    step(f"{name} dump", lambda: dump(name, "current"))

# ----------------------------------------------------------------------------------------------------------------
# 7. v3 column defaults (initial-default / write-default) through the Java API (Spark SQL refuses DEFAULT on v3).
# ----------------------------------------------------------------------------------------------------------------
name = "defaults_v3"
table(name, 3, "rows 1-2 written; then columns added through the Java API with initial-default (int 42, string "
               "'dflt', struct field with default); row 3 written by Spark after (write-default)", writer="spark+java")
def defaults():
    t = f"local.db.{name}"
    sql(f"CREATE TABLE {t} (id int, st struct<a:int>) USING iceberg {props(3)}")
    sql(f"INSERT INTO {t} VALUES (1, named_struct('a', 1)), (2, NULL)")
    tbl = load(name)
    types = jvm.org.apache.iceberg.types.Types
    lit = jvm.org.apache.iceberg.expressions.Literal
    tbl.updateSchema().addColumn("n", types.IntegerType.get(), "doc", lit.of(42)) \
        .addColumn("s", types.StringType.get(), "doc", lit.of("dflt")) \
        .addColumn("st", "b", types.LongType.get(), "doc", lit.of(jvm.java.lang.Long(7))).commit()
    sql(f"REFRESH TABLE {t}")
    sql(f"INSERT INTO {t} (id, st, n, s) VALUES (3, named_struct('a', 3, 'b', 30), 300, 'given')")
    corpus["tables"][name]["schema"] = str(load(name).schema().toString())
if step(f"{name} defaults", defaults):
    step(f"{name} dump", lambda: dump(name, "current"))

# ----------------------------------------------------------------------------------------------------------------
# 8. Metadata and file-format variants.
# ----------------------------------------------------------------------------------------------------------------
variants = {
    "gzipmeta_v2": (2, "'write.metadata.compression-codec'='gzip'", "metadata.json gzip-compressed (*.gz.metadata.json)"),
    "metrics_v2": (2, "'write.metadata.metrics.default'='none', 'write.metadata.metrics.column.id'='full', "
                      "'write.metadata.metrics.column.s'='truncate(2)', 'write.metadata.metrics.column.x'='counts'",
                   "metrics modes: default none, id full, s truncate(2), x counts"),
    "avrodata_v2": (2, "'write.format.default'='avro'", "data files in Avro"),
    "orcdata_v2": (2, "'write.format.default'='orc'", "data files in ORC"),
    "manymanifests_v2": (2, "'commit.manifest-merge.enabled'='false'", "20 appends, manifest merge off: 20 manifests"),
}
if FMT != "parquet":
    del variants["avrodata_v2"], variants["orcdata_v2"]
for name, (v, extra, notes) in variants.items():
    table(name, v, notes)
    def make():
        t = f"local.db.{name}"
        sql(f"CREATE TABLE {t} (id int, s string, x double) USING iceberg PARTITIONED BY (bucket(2, id)) {props(v, extra)}")
        for k in range(20 if name == "manymanifests_v2" else 2):
            sql(f"INSERT INTO {t} VALUES " + ", ".join(f"({k * 10 + i}, 'value-{k}-{i}', {i}.5)" for i in range(10)))
    if step(f"{name} make", make):
        step(f"{name} dump", lambda: dump(name, "current"))

# ----------------------------------------------------------------------------------------------------------------
# 9. Avro and ORC corpora only: a table of Parquet and Avro (and ORC) data files, every codec of the format, Parquet
# deletes on the format's data.
# ----------------------------------------------------------------------------------------------------------------
if FMT != "parquet":
    name = "mixed_v2"
    table(name, 2, "merge-on-read, bucket(2, id): rows 0-99 in Parquet files, then write.format.default=avro and rows "
                   "100-199 in Avro files" + (", then write.format.default=orc and rows 200-299 in ORC files" if FMT == "orc" else "")
                   + f"; DELETE id % 10 = 3 across all ({FMT} position deletes); UPDATE id 150")
    def mixed():
        t = f"local.db.{name}"
        m = "'write.delete.mode'='merge-on-read', 'write.update.mode'='merge-on-read'"
        sql(f"CREATE TABLE {t} (id int, s string, x double) USING iceberg PARTITIONED BY (bucket(2, id)) {props(2, m)}")
        sql(f"ALTER TABLE {t} SET TBLPROPERTIES ('write.format.default'='parquet')")
        spark.range(0, 100).selectExpr("cast(id AS int) AS id", "concat('p', id) AS s", "cast(id AS double) / 4 AS x").coalesce(1).writeTo(t).append()
        sql(f"ALTER TABLE {t} SET TBLPROPERTIES ('write.format.default'='avro')")
        spark.range(100, 200).selectExpr("cast(id AS int) AS id", "concat('a', id) AS s", "cast(id AS double) / 4 AS x").coalesce(1).writeTo(t).append()
        if FMT == "orc":
            sql(f"ALTER TABLE {t} SET TBLPROPERTIES ('write.format.default'='orc')")
            spark.range(200, 300).selectExpr("cast(id AS int) AS id", "concat('o', id) AS s", "cast(id AS double) / 4 AS x").coalesce(1).writeTo(t).append()
        sql(f"DELETE FROM {t} WHERE id % 10 = 3")
        sql(f"UPDATE {t} SET s = 'updated' WHERE id = 150")
        data = {r[0] for r in sql(f"SELECT DISTINCT file_format FROM {t}.data_files").collect()}
        assert data == ({"PARQUET", "AVRO", "ORC"} if FMT == "orc" else {"PARQUET", "AVRO"}), data
    if step(f"{name} mixed", mixed):
        step(f"{name} dump", lambda: dump(name, "current"))
        for i, (sid, _) in enumerate(snapshots(name)):
            step(f"{name} dump snapshot {i}", lambda: dump(name, f"snapshot_{i}", ("snapshot", sid)))

    name = "codecs_v2"
    CODECS = ("uncompressed", "snappy", "zstd", "gzip") if FMT == "avro" else ("none", "zlib", "snappy", "zstd", "lz4", "lzo")
    table(name, 2, f"one insert per write.{FMT}.compression-codec: " + ", ".join(CODECS) + (" (gzip = deflate)" if FMT == "avro" else ""))
    def codecs():
        t = f"local.db.{name}"
        sql(f"CREATE TABLE {t} (id int, s string, x double) USING iceberg {props(2)}")
        for k, codec in enumerate(CODECS):
            sql(f"ALTER TABLE {t} SET TBLPROPERTIES ('write.{FMT}.compression-codec'='{codec}')")
            sql(f"INSERT INTO {t} VALUES " + ", ".join(f"({k * 100 + i}, '{codec}-{i}', {i}.25)" for i in range(50)))
    if step(f"{name} codecs", codecs):
        step(f"{name} dump", lambda: dump(name, "current"))

    parquet_deletes_on_other()

# ----------------------------------------------------------------------------------------------------------------
finish()
