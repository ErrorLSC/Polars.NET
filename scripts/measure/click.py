"""ClickBench's 43 queries (github.com/ClickHouse/ClickBench) over its table of page views: the data and the other engines' times. See run.sh.

data <hits.parquet> <folder> <rows>   the first rows (0: all) as folder/hits.parquet, its days, times and texts in types of their own (the file has numbers and bytes)
queries <queries.sql> <polars.sql> <folder>   the queries as folder/click.sql, one a line, in SQL that DuckDB and this engine read; Polars' own, in its API, beside them
duck|polars <folder> <seconds>        each query's time, least and median, a line each
"""
import re, statistics, sys, time


def data(source, folder, rows):
    import duckdb
    db = duckdb.connect(config={"memory_limit": "10GB"})
    names = db.execute("SELECT column_name, column_type FROM (DESCRIBE SELECT * FROM read_parquet(?, binary_as_string=True))", [source]).fetchall()
    # (Rows of the file's own row groups; the days are counted from 1970, the times in seconds.)
    columns = ", ".join(f"make_timestamp({n}::BIGINT * 1000000) AS {n}" if n in ("EventTime", "ClientEventTime", "LocalEventTime")
                        else f"make_date({n}::INTEGER) AS {n}" if n == "EventDate" else n for n, _ in names)
    limit = f" LIMIT {rows}" if int(rows) else ""
    db.execute(f"COPY (SELECT {columns} FROM read_parquet('{source}', binary_as_string=True){limit}) TO '{folder}/hits.parquet' (FORMAT parquet, COMPRESSION snappy)")
    print(db.execute(f"SELECT count(*), min(EventDate), max(EventTime) FROM '{folder}/hits.parquet'").fetchall())


def queries(sql, polars, folder):
    with open(sql) as f, open(f"{folder}/click.sql", "w") as out:
        out.writelines(line.strip().rstrip(";").replace("toDateTime(EventTime)", "EventTime") + "\n" for line in f if line.strip())
    with open(polars) as f, open(f"{folder}/click-polars.py", "w") as out:
        out.writelines(line.strip().rstrip(";") + "\n" for line in f if line.strip())


def run(engine, folder, seconds):
    if engine == "duck":
        import duckdb
        db = duckdb.connect(config={"memory_limit": "12GB", "enable_object_cache": True})
        db.execute(f"CREATE VIEW hits AS SELECT * FROM read_parquet('{folder}/hits.parquet')")
        texts = open(f"{folder}/click.sql").read().splitlines()
        ask = lambda text: db.sql(text).to_arrow_table()
    else:
        import polars as pl
        from datetime import date
        texts = open(f"{folder}/click-polars.py").read().splitlines()
        def ask(text):
            hits = pl.scan_parquet(f"{folder}/hits.parquet")
            return eval(text.replace(".collect()", ".collect(engine='streaming')"), {"pl": pl, "date": date, "hits": hits})
    for at, text in enumerate(texts, 1):
        times, start = [], time.time()
        try:
            while len(times) < 3 or time.time() - start < float(seconds):
                a = time.perf_counter()
                ask(text)
                times.append((time.perf_counter() - a) * 1e3)
            print(f"q{at:02} {min(times):10.1f} {statistics.median(times[1:]):10.1f}", flush=True)
        except Exception as e:
            print(f"q{at:02} failed {str(e).splitlines()[0][:200]}", flush=True)


command, *rest = sys.argv[1:]
{"data": data, "queries": queries, "duck": lambda *a: run("duck", *a), "polars": lambda *a: run("polars", *a)}[command](*rest)
