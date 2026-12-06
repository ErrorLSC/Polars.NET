"""Runs Spark SQL over Iceberg tables at paths (a Hadoop catalog: Spark 4.1 + Iceberg 1.12) for the integration tests.

Usage: python -I iceberg_path.py <warehouse>, with a JSON list of statements on stdin. The catalog is `local`: the table
`local.db.t` is the directory <warehouse>/db/t. A statement starting with "Q:" is a query whose rows (each one string
column) are printed as one JSON line: {"rows": [...]}; with "T:" (DESCRIBE, SHOW ...) each row's columns are joined by
tabs; with "E:" a statement expected to fail prints its error's line (or "OK"); the others are run. Times are in UTC (spark.sql.session.timeZone). Two statements go through Iceberg's Java API
(for what Spark SQL cannot make): "JCREATE:" + JSON {"name", "schema" (Iceberg schema JSON), "spec" ([kind, column,
argument] for identity/bucket/truncate), "properties"} creates a table of format version 2; "JEQDELETE:" + JSON {"name",
"columns" (dotted paths), "rows" (objects by column; a nested key's struct given as null by "<struct>": null), and for a
partitioned table "partition" (the partition's values, of the table's spec)} commits one Parquet equality delete file of
those rows. "MERGESCHEMA:" + JSON {"name", "sql"} appends the query's rows with Spark's schema evolution
(DataFrameWriterV2, merge-schema; the table needs write.spark.accept-any-schema). Two read a table through the Java API
(for the types Spark cannot read: nanosecond timestamps, CRS other than OGC:CRS84, edges other than spherical):
"JREAD:" + name prints the rows of Iceberg's generic reader, each as its fields joined by tabs (binaries in hex, nanosecond
timestamps as their nanoseconds, variants as Java renders them), sorted; "JMETRICS:" + name prints, for each ORC data file of
the current snapshot, each column's bounds as Java's OrcMetrics takes them from the file and as the manifest has them
("id lower upper | lower upper", hex, "-" for none); "JKEYS:" + JSON {"name", "rows" (objects by
column: nanoseconds for nanosecond timestamps)} prints the partition path Java's PartitionKey gives each row. Geospatial
types are enabled (spark.sql.geospatial.enabled). "JDEFAULT:" + JSON {"name", "changes": [...]} commits one schema
update of column defaults through Java's UpdateSchema (Spark SQL sets none): {"add": name, "parent": struct path or
absent, "type": primitive type text, "default": its JSON single value, "required": bool, "doc": text} adds a column with
a default (addColumn / addRequiredColumn), {"set": dotted path, "type": its type text, "default": JSON value or null}
changes a write default (updateColumnDefault; null removes it); "E:" before "JDEFAULT:" prints the error line (or "OK").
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
         .config("spark.sql.geospatial.enabled", "true")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
jvm = spark._jvm
gateway = spark.sparkContext._gateway


def catalog():
    return jvm.org.apache.iceberg.hadoop.HadoopCatalog(spark._jsc.hadoopConfiguration(), warehouse)


def ident(name):
    return jvm.org.apache.iceberg.catalog.TableIdentifier.parse(f"db.{name}")


def java_create(c):
    schema = jvm.org.apache.iceberg.SchemaParser.fromJson(json.dumps(c["schema"]))
    b = jvm.org.apache.iceberg.PartitionSpec.builderFor(schema)
    for kind, column, arg in c.get("spec", []):
        b = b.identity(column) if kind == "identity" else b.bucket(column, arg) if kind == "bucket" else b.truncate(column, arg)
    props = jvm.java.util.HashMap()
    props.put("format-version", "2")
    for k, v in c.get("properties", {}).items():
        props.put(k, v)
    spark.sql("CREATE NAMESPACE IF NOT EXISTS local.db")
    catalog().createTable(ident(c["name"]), schema, b.build(), props)


def java_eq_delete(c):
    tbl = catalog().loadTable(ident(c["name"]))
    schema = tbl.schema()
    cols = jvm.java.util.ArrayList()
    for column in c["columns"]:
        cols.add(column)
    ids = gateway.new_array(jvm.int, len(c["columns"]))
    for j, column in enumerate(c["columns"]):
        ids[j] = schema.findField(column).fieldId()
    del_schema = schema.select(cols)
    factory = (getattr(jvm.org.apache.iceberg.data, "GenericFileWriterFactory$Builder")(tbl)
               .deleteFileFormat(jvm.org.apache.iceberg.FileFormat.PARQUET).equalityFieldIds(ids).equalityDeleteRowSchema(del_schema).build())
    files = jvm.org.apache.iceberg.io.OutputFileFactory.builderFor(tbl, 1, 7).format(jvm.org.apache.iceberg.FileFormat.PARQUET).build()
    spec = tbl.spec()
    if "partition" in c:
        part = jvm.org.apache.iceberg.data.GenericRecord.create(spec.partitionType())
        for j, value in enumerate(c["partition"]):
            part.set(j, value)
        w = factory.newEqualityDeleteWriter(files.newOutputFile(spec, part), spec, part)
    else:
        w = factory.newEqualityDeleteWriter(files.newOutputFile(), spec, None)

    def record(struct_type, values, prefix):
        r = jvm.org.apache.iceberg.data.GenericRecord.create(struct_type)
        for field in struct_type.fields():
            name = field.name()
            path = prefix + name
            if field.type().isStructType():
                if values.get(path, "absent") is None:
                    r.setField(name, None)
                else:
                    r.setField(name, record(field.type().asStructType(), values, path + "."))
            elif path in values:
                v = values[path]
                r.setField(name, None if v is None else jvm.java.lang.Integer(v) if isinstance(v, int) and field.type().typeId().toString() == "INTEGER"
                           else jvm.java.lang.Long(v) if isinstance(v, int) else v)
        return r

    for row in c["rows"]:
        w.write(record(del_schema.asStruct(), row, ""))
    w.close()
    tbl.newRowDelta().addDeletes(w.toDeleteFile()).commit()


def java_literal(t, v):
    ty = jvm.org.apache.iceberg.types.Types.fromPrimitiveString(t)
    lit = jvm.org.apache.iceberg.expressions.Literal
    if v is None:
        return ty, None
    if t.startswith("decimal"):
        return ty, lit.of(jvm.java.math.BigDecimal(v)).to(ty)
    if t == "binary" or t.startswith("fixed"):
        return ty, lit.of(jvm.java.nio.ByteBuffer.wrap(bytearray(bytes.fromhex(v)))).to(ty)
    if t in ("float", "double"):
        return ty, lit.of(float(v)).to(ty)
    return ty, lit.of(v).to(ty)  # booleans, integers, strings; dates, times, timestamps and uuids from their text


def java_defaults(c):
    update = catalog().loadTable(ident(c["name"])).updateSchema()
    for change in c["changes"]:
        ty, value = java_literal(change["type"], change.get("default"))
        if "set" in change:
            update = update.updateColumnDefault(change["set"], value)
        elif change.get("required"):
            update = (update.addRequiredColumn(change["parent"], change["add"], ty, change.get("doc"), value) if change.get("parent")
                      else update.addRequiredColumn(change["add"], ty, change.get("doc"), value))
        else:
            update = (update.addColumn(change["parent"], change["add"], ty, change.get("doc"), value) if change.get("parent")
                      else update.addColumn(change["add"], ty, change.get("doc"), value))
    update.commit()


def java_value(v):
    if v is None:
        return ""
    if isinstance(v, (bool, int, float, str)):
        return str(v)
    if isinstance(v, (bytes, bytearray)):  # a fixed's byte[] (py4j hands it over as bytes)
        return bytes(v).hex()
    cls = v.getClass().getName()
    if "ByteBuffer" in cls:
        return bytes(jvm.org.apache.iceberg.util.ByteBuffers.toByteArray(v)).hex()
    if cls == "java.time.LocalDateTime":
        return str(jvm.org.apache.iceberg.util.DateTimeUtil.nanosFromTimestamp(v))
    if cls == "java.time.OffsetDateTime":
        return str(jvm.org.apache.iceberg.util.DateTimeUtil.nanosFromTimestamptz(v))
    return v.toString()


def java_metrics(name):
    """Each ORC data file of the table's current snapshot: its bounds as Java's OrcMetrics takes them from the file
    against those of its manifest entry, one line per column id: "id lower upper | manifest lower upper" (hex)."""
    tbl = catalog().loadTable(ident(name))
    config = jvm.org.apache.iceberg.MetricsConfig.forTable(tbl)
    lines = []
    for f in list(tbl.currentSnapshot().addedDataFiles(tbl.io())):
        m = jvm.org.apache.iceberg.orc.OrcMetrics.fromInputFile(tbl.io().newInputFile(f.location()), config)
        def hexes(bounds):
            return {int(k): bytes(jvm.org.apache.iceberg.util.ByteBuffers.toByteArray(v)).hex() for k, v in dict(bounds or {}).items()}
        jl, ju, ml, mu = hexes(m.lowerBounds()), hexes(m.upperBounds()), hexes(f.lowerBounds()), hexes(f.upperBounds())
        for i in sorted(set(jl) | set(ju) | set(ml) | set(mu)):
            lines.append(f"{i} {jl.get(i, '-')} {ju.get(i, '-')} | {ml.get(i, '-')} {mu.get(i, '-')}")
    return lines


def java_read(name):
    it = jvm.org.apache.iceberg.data.IcebergGenerics.read(catalog().loadTable(ident(name))).build().iterator()
    rows = []
    while it.hasNext():
        r = it.next()
        rows.append("\t".join(java_value(r.get(i)) for i in range(r.size())))
    return sorted(rows)


def java_keys(c):
    tbl = catalog().loadTable(ident(c["name"]))
    schema = tbl.schema()
    wrapper = jvm.org.apache.iceberg.data.InternalRecordWrapper(schema.asStruct())
    dt = jvm.org.apache.iceberg.util.DateTimeUtil
    paths = []
    for row in c["rows"]:
        rec = jvm.org.apache.iceberg.data.GenericRecord.create(schema)
        for column, v in row.items():
            t = schema.findField(column).type().toString()
            rec.setField(column, None if v is None
                         else dt.timestampFromNanos(jvm.java.lang.Long.valueOf(str(v))) if t == "timestamp_ns"
                         else dt.timestamptzFromNanos(jvm.java.lang.Long.valueOf(str(v))) if t == "timestamptz_ns"
                         else jvm.java.lang.Integer(v) if t == "int" else v)
        key = jvm.org.apache.iceberg.PartitionKey(tbl.spec(), schema)
        key.partition(wrapper.wrap(rec))
        paths.append(tbl.spec().partitionToPath(key))
    return paths


for statement in statements:
    if statement.startswith("JREAD:"):
        print(json.dumps({"rows": java_read(statement[len("JREAD:"):])}), flush=True)
        continue
    if statement.startswith("JMETRICS:"):
        print(json.dumps({"rows": java_metrics(statement[len("JMETRICS:"):])}), flush=True)
        continue
    if statement.startswith("JKEYS:"):
        print(json.dumps({"rows": java_keys(json.loads(statement[len("JKEYS:"):]))}), flush=True)
        continue
    if statement.startswith("JCREATE:"):
        java_create(json.loads(statement[len("JCREATE:"):]))
        continue
    if statement.startswith("JDEFAULT:") or statement.startswith("E:JDEFAULT:"):
        expected = statement.startswith("E:")
        try:
            java_defaults(json.loads(statement[len("E:JDEFAULT:" if expected else "JDEFAULT:"):]))
            rows = ["OK"]
        except Exception as e:
            if not expected:
                raise
            rows = [next((l for l in str(e).split("\n") if "Exception" in l or "Cannot" in l or "Invalid" in l), str(e).split("\n")[0])[:500]]
        if expected:
            print(json.dumps({"rows": rows}), flush=True)
        continue
    if statement.startswith("JEQDELETE:"):
        java_eq_delete(json.loads(statement[len("JEQDELETE:"):]))
        continue
    if statement.startswith("MERGESCHEMA:"):
        c = json.loads(statement[len("MERGESCHEMA:"):])
        spark.sql(c["sql"]).writeTo(f"local.db.{c['name']}").option("merge-schema", "true").append()
        continue
    if statement.startswith("E:"):
        try:
            spark.sql(statement[2:]).collect()
            rows = ["OK"]
        except Exception as e:
            rows = [next((l for l in str(e).split("\n") if "Exception" in l or "Cannot" in l), str(e).split("\n")[0])[:500]]
        print(json.dumps({"rows": rows}), flush=True)
        continue
    if statement.startswith("Q:"):
        rows = [row[0] for row in spark.sql(statement[2:]).collect()]
        print(json.dumps({"rows": rows}), flush=True)
    elif statement.startswith("T:"):
        rows = ["\t".join("" if v is None else str(v) for v in row) for row in spark.sql(statement[2:]).collect()]
        print(json.dumps({"rows": rows}), flush=True)
    else:
        spark.sql(statement)
spark.stop()
