import duckdb, sys, time, statistics
# What `run.sh time nest` times, as DuckDB does it over a table of its own in memory (run.sh duck-nest; T: the threads).
D, threads = sys.argv[1] + "/", sys.argv[2]
db = duckdb.connect(config={"threads": threads, "memory_limit": "10GB", "preserve_insertion_order": True})
db.execute(f"CREATE TABLE nest AS SELECT * FROM \x27{D}nest.parquet\x27")
print("duckdb", duckdb.__version__, "threads", threads)
cases = [(f"sum(m[k3]) {keep} % kept", f"SELECT sum(m[\x27k3\x27]) FROM nest WHERE sel < {keep}") for keep in (10, 50, 90)] + [
    ("sum(list_sum(l))", "SELECT sum(list_sum(l)) FROM nest"),
    ("GROUP BY m", "SELECT count(*), sum(n * n) FROM (SELECT m, count(*) AS n FROM nest GROUP BY m)"),
    ("GROUP BY g", "SELECT count(*), sum(n * n) FROM (SELECT g, count(*) AS n FROM nest GROUP BY g)"),
    ("l, 50 % kept", "SELECT l FROM nest WHERE sel < 50"),
    ("l in the order of a hash", "SELECT l FROM nest ORDER BY hash(id)"),
    ("id in the order of a hash", "SELECT id FROM nest ORDER BY hash(id)"),
]
for name, sql in cases:
    times, start, said = [], time.time(), ""
    while time.time() - start < 2 or len(times) < 5:
        a = time.perf_counter()
        rows = 0
        for batch in db.sql(sql).to_arrow_reader(65536):
            rows += batch.num_rows
            if batch.num_rows == 1: said = str(batch.to_pylist()[0])
        times.append(time.perf_counter() - a)
    print(f"{name:28} {statistics.median(times[len(times) // 3:]) * 1e3:8.2f} ms  {rows} rows {said}")
