import duckdb, sys
# The tables of `run.sh time nest`: lists and maps as DuckDB writes them to Parquet (run.sh nest-data).
#   nest.parquet    4M rows: id, sel (0..99), g (the map is one of 100000), m MAP(VARCHAR, INTEGER) of 8 entries (in an order that
#                   differs from map to map), l BIGINT[] of 20 items
#   nest64.parquet  1M rows: id, sel, g, m of 64 entries
D = sys.argv[1] + "/"
db = duckdb.connect(config={"memory_limit": "8GB"})
def table(name, rows, entries, items):
    l = f", list_transform(range({items}), lambda j: (hash(i * {items} + j) % 1000000)::BIGINT) AS l" if items else ""
    db.execute(f"""COPY (SELECT i AS id, (hash(i) % 100)::INTEGER AS sel, (i % 100000)::INTEGER AS g,
        map(list_transform(range({entries}), lambda j: \x27k\x27 || ((j + i % 100000) % {entries})), list_transform(range({entries}), lambda j: ((i % 100000) * 31 + (j + i % 100000) % {entries})::INTEGER)) AS m{l}
        FROM range({rows}) t(i)) TO \x27{D}{name}.parquet\x27 (FORMAT parquet, COMPRESSION snappy)""")
    print(db.execute(f"SELECT count(*), sum(m[\x27k3\x27]), count(DISTINCT m) FROM \x27{D}{name}.parquet\x27").fetchall(), db.execute(f"DESCRIBE SELECT * FROM \x27{D}{name}.parquet\x27").fetchall())
table("nest", 4_000_000, 8, 20)
table("nest64", 1_000_000, 64, 0)
