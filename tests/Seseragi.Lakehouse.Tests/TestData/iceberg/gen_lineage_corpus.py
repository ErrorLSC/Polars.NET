# Iceberg v3 row lineage corpus (Spark 4.1.1 + Iceberg 1.12, Hadoop catalog): tables whose snapshots exercise row
# lineage, and for every snapshot (and branch) the rows Spark reads with its metadata columns _row_id and
# _last_updated_sequence_number, as the oracle of a reader's row lineage.
#
# Writes under $ICE_CORPUS_ROOT/lineage (default /tmp/iceberg-corpus/lineage): warehouse/db/<table> and corpus.json.
# Run (three limits, see AGENTS.md):
#   ICE_CORPUS_ROOT=/tmp/iceberg-corpus SPARK_USER=corpus HADOOP_USER_NAME=corpus JAVA_HOME=$HOME/.local/jdk-21 \
#     ~/.cache/seseragi/iceberg-spark41-venv/bin/python -I gen_lineage_corpus.py
# then copy <root>/lineage to TestData/iceberg/lineage and MOVE <root> away (unmapped paths must not read).
import os, json, shutil, datetime
from pyspark.sql import SparkSession

ROOT = os.path.join(os.environ.get("ICE_CORPUS_ROOT", "/tmp/iceberg-corpus"), "lineage")
WH = os.path.join(ROOT, "warehouse")
shutil.rmtree(ROOT, ignore_errors=True)
os.makedirs(WH)
HOME = os.path.expanduser("~")
spark = (SparkSession.builder.master("local[2]").appName("lineage-corpus")
    .config("spark.ui.enabled", "false").config("spark.sql.session.timeZone", "UTC")
    .config("spark.jars.packages", "org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0")
    .config("spark.jars.ivy", os.path.join(HOME, ".ivy2.5.2"))
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.local.type", "hadoop").config("spark.sql.catalog.local.warehouse", WH)
    .config("spark.sql.catalog.local.cache-enabled", "false").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
sql = spark.sql
sql("CREATE NAMESPACE IF NOT EXISTS local.db")
MOR = "'write.delete.mode'='merge-on-read','write.update.mode'='merge-on-read','write.merge.mode'='merge-on-read'"
COW = "'write.delete.mode'='copy-on-write','write.update.mode'='copy-on-write','write.merge.mode'='copy-on-write'"
MERGE = "MERGE INTO local.db.{t} t USING (SELECT * FROM VALUES (5,'M'),(9,'N') AS v(id,s)) v ON t.id = v.id WHEN MATCHED THEN UPDATE SET s = v.s WHEN NOT MATCHED THEN INSERT *"

TABLES = {
    "appends": ("'format-version'='3'", [
        "INSERT INTO local.db.{t} VALUES (1,'a'),(2,'b'),(3,'c')",
        "INSERT INTO local.db.{t} VALUES (4,'d'),(5,'e')",
        "INSERT INTO local.db.{t} SELECT * FROM VALUES (6,'f') UNION ALL SELECT * FROM VALUES (7,'g')",
    ], "deletion vectors, MoR update/merge (lineage columns in new files), compaction, manifest rewrite"),
    "mor": (f"'format-version'='3',{MOR}", [
        "INSERT INTO local.db.{t} VALUES (1,'a'),(2,'b'),(3,'c')",
        "INSERT INTO local.db.{t} VALUES (4,'d'),(5,'e'),(6,'f')",
        "DELETE FROM local.db.{t} WHERE id IN (1, 4)",
        "DELETE FROM local.db.{t} WHERE id = 2",
        "UPDATE local.db.{t} SET s = 'X' WHERE id = 3",
        MERGE,
        "CALL local.system.rewrite_data_files(table => 'db.{t}', options => map('rewrite-all','true'))",
        "CALL local.system.rewrite_manifests('db.{t}')",
    ], ""),
    "cow": (f"'format-version'='3',{COW}", [
        "INSERT INTO local.db.{t} VALUES (1,'a'),(2,'b'),(3,'c')",
        "INSERT INTO local.db.{t} VALUES (4,'d'),(5,'e'),(6,'f')",
        "UPDATE local.db.{t} SET s = 'X' WHERE id = 2",
        "DELETE FROM local.db.{t} WHERE id = 3",
        MERGE,
    ], "copy-on-write: carried rows keep their ids and sequence numbers, updated ones their ids"),
    "upgraded": (f"'format-version'='2',{MOR}", [
        "INSERT INTO local.db.{t} VALUES (1,'a'),(2,'b'),(3,'c')",
        "INSERT INTO local.db.{t} VALUES (4,'d'),(5,'e')",
        "DELETE FROM local.db.{t} WHERE id IN (1, 4)",
        "ALTER TABLE local.db.{t} SET TBLPROPERTIES ('format-version'='3')",
        "INSERT INTO local.db.{t} VALUES (6,'f')",
        "DELETE FROM local.db.{t} WHERE id = 2",
    ], "v2 then v3: old snapshots without lineage; old manifests (deleted entries first) get ids after the upgrade"),
    "upgraded_posdel": (f"'format-version'='2',{MOR},'write.delete.granularity'='file'", [
        "INSERT INTO local.db.{t} SELECT * FROM VALUES (1,'a'),(2,'b'),(3,'c'),(4,'d') AS v(id,s)",
        "INSERT INTO local.db.{t} SELECT * FROM VALUES (5,'e'),(6,'f'),(7,'g') AS v(id,s)",
        "DELETE FROM local.db.{t} WHERE id IN (2, 6)",
        "ALTER TABLE local.db.{t} SET TBLPROPERTIES ('format-version'='3')",
        "DELETE FROM local.db.{t} WHERE id = 3",
        "DELETE FROM local.db.{t} WHERE id = 7",
    ], "v2 position deletes then a DV on the same file (the DV holds them)"),
    "branched": (f"'format-version'='3',{MOR}", [
        "INSERT INTO local.db.{t} VALUES (1,'a'),(2,'b')",
        "ALTER TABLE local.db.{t} CREATE BRANCH b1",
        "INSERT INTO local.db.{t}.branch_b1 VALUES (3,'c')",
        "INSERT INTO local.db.{t} VALUES (4,'d')",
        "DELETE FROM local.db.{t}.branch_b1 WHERE id = 1",
    ], "row ids assigned off main too"),
    "partitioned": (f"'format-version'='3',{MOR}", [
        "INSERT INTO local.db.{t} VALUES (1,'x'),(2,'y'),(3,'x'),(4,'y')",
        "DELETE FROM local.db.{t} WHERE id IN (1, 2)",
        "DELETE FROM local.db.{t} WHERE id = 3",
    ], "one Puffin of two DVs, then one of them replaced"),
}

def rows(q):
    return sorted([[r[0], r[1], r[2]] for r in sql(q).collect()], key=lambda r: r[0])

out = {"spark": spark.version, "iceberg": "1.12.0", "generated": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"), "tables": {}}
for t, (props, steps, notes) in TABLES.items():
    part = "PARTITIONED BY (s) " if t == "partitioned" else ""
    sql(f"CREATE TABLE local.db.{t} (id int, s string) USING iceberg {part}TBLPROPERTIES ({props})")
    for step in steps: sql(step.format(t=t)).collect()
    snaps = [(r.snapshot_id, r.committed_at) for r in sql(f"SELECT snapshot_id, committed_at FROM local.db.{t}.snapshots ORDER BY committed_at").collect()]
    meta = json.load(open(f"{WH}/db/{t}/metadata/v{int(open(f'{WH}/db/{t}/metadata/version-hint.text').read())}.metadata.json"))
    entry = {"notes": notes, "format_version": meta["format-version"], "next_row_id": meta.get("next-row-id"), "snapshots": [], "refs": {}}
    v3 = {s["snapshot-id"] for s in meta["snapshots"] if "first-row-id" in s}
    for sid, _ in snaps:
        snap = {"id": sid, "lineage": sid in v3}
        try:
            snap["rows"] = rows(f"SELECT id, _row_id, _last_updated_sequence_number FROM local.db.{t} VERSION AS OF {sid}")
        except Exception as e:  # snapshots of a v2 table: no metadata columns (rows read without lineage)
            snap["rows"] = None
            snap["plain"] = sorted(r[0] for r in sql(f"SELECT id FROM local.db.{t} VERSION AS OF {sid}").collect())
        entry["snapshots"].append(snap)
    for name in meta.get("refs", {}):
        entry["refs"][name] = rows(f"SELECT id, _row_id, _last_updated_sequence_number FROM local.db.{t}" + ("" if name == "main" else f".branch_{name}"))
    out["tables"][t] = entry
    print(t, "snapshots", len(snaps), "next-row-id", meta.get("next-row-id"), flush=True)
json.dump(out, open(os.path.join(ROOT, "corpus.json"), "w"), indent=1)
print("written", ROOT)
