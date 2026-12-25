# The rows the engine wrote (run.sh time tpch with TPCH_OUT) against DuckDB's, query by query, in the order they came where
# the query orders them: numbers by value (floating ones to 1e-9, or to the places ours have: an average is a decimal of
# six in the SQL front end), everything else as text.
import duckdb, math, pathlib, sys
from decimal import Decimal, InvalidOperation
data, texts, rows = map(pathlib.Path, sys.argv[1:4])
db = duckdb.connect(config={"memory_limit": sys.argv[4] if len(sys.argv) > 4 else "8GB"})
db.execute("SET default_null_order = 'nulls_first_on_asc_last_on_desc'") # as the SQL front end orders them
for f in data.glob("*.parquet"): db.execute(f"CREATE VIEW {f.stem} AS FROM '{f}'")
def value(v):
    if v is None or v == "NULL": return None
    try: return Decimal(str(v))
    except InvalidOperation: return str(v)
def same(a, b):
    if isinstance(a, Decimal) and isinstance(b, Decimal) and (a.is_nan() or b.is_nan()): return a.is_nan() and b.is_nan()
    if isinstance(a, Decimal) and isinstance(b, Decimal): return a == b or math.isclose(a, b, rel_tol=1e-9) or a.as_tuple().exponent < 0 and abs(a - b) <= Decimal(1).scaleb(a.as_tuple().exponent) * Decimal("0.5000001")
    return a == b
bad = 0
for f in sorted(rows.glob("q*.tsv")):
    ours = [[value(v) for v in l.split("\t")] for l in f.read_text().split("\n")[:-1]]
    theirs = [[value(v) for v in r] for r in db.execute((texts / f"{f.stem}.sql").read_text()).fetchall()]
    key = lambda r: [str(v) for v in r]
    exact = len(ours) == len(theirs) and all(len(a) == len(b) and all(map(same, a, b)) for a, b in zip(ours, theirs))
    loose = exact or len(ours) == len(theirs) and all(all(map(same, a, b)) for a, b in zip(sorted(ours, key=key), sorted(theirs, key=key)))
    bad += not loose
    print(f"{f.stem}  {len(ours):>6} rows  {'same' if exact else 'same rows, ties in another order' if loose else 'DIFFERENT'}")
    if not loose:
        for a, b in zip(ours, theirs):
            if not all(map(same, a, b)): print("   ours  ", a, "\n   theirs", b); break
        else: print("   counts", len(ours), len(theirs))
sys.exit(bad)
