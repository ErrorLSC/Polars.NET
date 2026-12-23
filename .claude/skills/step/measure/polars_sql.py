# The texts of a folder (qNN.sql) over a folder of Parquet tables, by Python Polars' SQL, read from the files by each run: both engines.
#   polars_sql.py <tables> <texts> [query ...]      POLARS_MAX_THREADS sets the threads; a text Polars' SQL does not take is said so.
import polars as pl, time, sys, os, glob
tables, texts, only = sys.argv[1], sys.argv[2], sys.argv[3:]
ctx = pl.SQLContext({os.path.basename(f)[:-8]: pl.scan_parquet(f) for f in sorted(glob.glob(tables + "/*.parquet"))})
print("threads", pl.thread_pool_size())
for f in sorted(glob.glob(texts + "/q*.sql")):
    q = os.path.basename(f)[:-4]
    if only and q not in only: continue
    try:
        lazy = ctx.execute(open(f).read().rstrip().rstrip(";"))
        line = []
        for e in ("in-memory", "streaming"):
            ts = []; s = time.time()
            while time.time() - s < float(os.environ.get("SECS", "1.5")) or len(ts) < 5:
                a = time.perf_counter(); rows = lazy.collect(engine=e).height; ts.append(time.perf_counter() - a)
            ts = sorted(ts[len(ts) // 3:]); line.append(f"{e} {ts[len(ts) // 2] * 1e3:8.1f} ms")
        print(f"{q}  {rows:6} rows  " + "  ".join(line))
    except Exception as x:
        print(f"{q}  not run: {str(x).splitlines()[0][:150]}")
