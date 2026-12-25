import duckdb, sys, time, statistics
# DuckDB over tables of its own in memory; a result is fetched as Arrow batches, as the engine gives its own.
D, threads = sys.argv[1] + "/", sys.argv[2]
db = duckdb.connect(config={"threads": threads, "memory_limit": "8GB", "preserve_insertion_order": True})
import pyarrow as pa
for name, file in (("li", "li.arrow"), ("t", "t.arrow")):
    with pa.OSFile(D + file) as f:
        table = pa.ipc.open_file(f).read_all()
    db.register("source", table)
    db.execute(f"CREATE TABLE {name} AS SELECT * FROM source")
    db.unregister("source")
print("duckdb", duckdb.__version__, "threads", db.execute("SELECT current_setting('threads')").fetchall()[0][0])
cases = [
    ("Q1", "SELECT l_returnflag, l_linestatus, sum(l_quantity), sum(l_extendedprice), sum(l_extendedprice*(1-l_discount)), sum(l_extendedprice*(1-l_discount)*(1+l_tax)), avg(l_quantity), avg(l_extendedprice), avg(l_discount), count(*) FROM li WHERE l_shipdate <= DATE '1998-09-02' GROUP BY ALL ORDER BY ALL"),
    ("Q6", "SELECT sum(l_extendedprice*l_discount) FROM li WHERE l_shipdate >= DATE '1994-01-01' AND l_shipdate < DATE '1995-01-01' AND l_discount BETWEEN 0.05 AND 0.07 AND l_quantity < 24"),
]
for most in (98, 49, 9, 0):
    for what, columns in (("12 columns", "*"), ("9 numbers", "* EXCLUDE (s0, s1, s2)"), ("s0", "s0"), ("s2", "s2")):
        cases.append((f"rows {most + 1}% {what}", f"SELECT {columns} FROM t WHERE sel <= {most}"))
for key in ("sel", "n0", "i0", "s0"):
    cases.append((f"group {key}", f"SELECT {key}, count(*), sum(i0), avg(d1), max(d2) FROM t GROUP BY {key}"))
for name, sets in (("rollup n0, sel", "ROLLUP (n0, sel)"), ("rollup sel, n0", "ROLLUP (sel, n0)"), ("rollup s0, sel", "ROLLUP (s0, sel)"), ("cube sel, n0", "CUBE (sel, n0)"), ("sets n0 and sel", "GROUPING SETS ((n0), (sel))"), ("sets i0 and s0", "GROUPING SETS ((i0), (s0))")):
    keys = ", ".join(k for k in ("sel", "n0", "i0", "s0") if k in sets)
    cases.append((name, f"SELECT {keys}, count(*), sum(i0), avg(d1), max(d2) FROM t GROUP BY {sets}"))
for name, sql in cases:
    times, start = [], time.time()
    while time.time() - start < 1.5 or len(times) < 5:
        a = time.perf_counter()
        for _ in db.sql(sql).to_arrow_reader(65536):
            pass
        times.append(time.perf_counter() - a)
    print(f"{name:20} {statistics.median(times[len(times) // 3:]) * 1e3:8.2f} ms")
