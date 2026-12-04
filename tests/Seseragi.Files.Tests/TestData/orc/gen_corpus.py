"""P0 oracle corpus: ORC files written by pyarrow (ORC C++) across its writer knobs, each with the table pyarrow reads
back as Arrow IPC (the expected result), and the source table when they differ.

Usage: python -I gen_corpus.py OUT_DIR [--small]
--small writes the few small files the repository's tests keep (tests/Seseragi.Files.Tests/TestData/orc).
"""
import sys, os, random, datetime as dt, decimal, itertools
import pyarrow as pa, pyarrow.orc as orc, pyarrow.ipc as ipc

out = sys.argv[1]
os.makedirs(out, exist_ok=True)
R = random.Random(20261204)
decimal.getcontext().prec = 60


def maybe(p_null, f):
    return lambda i: None if R.random() < p_null else f(i)


def col(n, f):
    return [f(i) for i in range(n)]


def words(i):
    return R.choice(["", "a", "orc", "Grüße", "日本語", "x" * 300, "tab\there", "naïve", "zz"])


def wide(n):
    """Every type pyarrow writes, nulls at several densities, edge values sprinkled in."""
    i64 = [-2**63, 2**63 - 1, 0, -1, 1]
    f64 = [float("nan"), float("inf"), float("-inf"), -0.0, 5e-324, 1.7976931348623157e308]
    epoch = dt.datetime(1970, 1, 1)
    ts_edge = [dt.datetime(1969, 12, 31, 23, 59, 59, 999999), dt.datetime(1900, 1, 1), dt.datetime(2015, 1, 1),
               dt.datetime(2014, 12, 31, 23, 59, 59, 1), dt.datetime(2038, 1, 19, 3, 14, 8), dt.datetime(1678, 1, 1),
               dt.datetime(2262, 4, 11), dt.datetime(1969, 12, 31, 23, 59, 59, 1)]
    cols = {
        "b": pa.array(col(n, maybe(0.1, lambda i: R.random() < 0.3)), pa.bool_()),
        "i8": pa.array(col(n, maybe(0.05, lambda i: R.randint(-128, 127))), pa.int8()),
        "i16": pa.array(col(n, maybe(0.05, lambda i: R.randint(-2**15, 2**15 - 1))), pa.int16()),
        "i32": pa.array(col(n, maybe(0.2, lambda i: R.randint(-2**31, 2**31 - 1))), pa.int32()),
        "i64": pa.array(col(n, maybe(0.02, lambda i: R.choice(i64) if R.random() < 0.05 else R.randint(-10**12, 10**12))), pa.int64()),
        "f32": pa.array(col(n, maybe(0.1, lambda i: R.choice(f64[:4]) if R.random() < 0.02 else R.uniform(-1e6, 1e6))), pa.float32()),
        "f64": pa.array(col(n, maybe(0.1, lambda i: R.choice(f64) if R.random() < 0.02 else R.gauss(0, 1e9))), pa.float64()),
        "s_low": pa.array(col(n, maybe(0.1, words)), pa.string()),
        "s_high": pa.array(col(n, maybe(0.1, lambda i: f"row-{R.getrandbits(40):x}")), pa.string()),
        "bin": pa.array(col(n, maybe(0.1, lambda i: R.randbytes(R.randint(0, 40)))), pa.binary()),
        "date": pa.array(col(n, maybe(0.1, lambda i: dt.date(1, 1, 1) + dt.timedelta(days=R.randint(0, 3652058)))), pa.date32()),
        "ts": pa.array(col(n, maybe(0.1, lambda i: R.choice(ts_edge) if R.random() < 0.05 else
                                    epoch + dt.timedelta(seconds=R.randint(-3 * 10**9, 3 * 10**9), microseconds=R.choice([0, 0, 1000, R.randint(0, 999999)])))),
                       pa.timestamp("us")),
        "ts_utc": pa.array(col(n, maybe(0.1, lambda i: (epoch + dt.timedelta(seconds=R.randint(-2 * 10**9, 2 * 10**9), microseconds=R.randint(0, 999999))).replace(tzinfo=dt.timezone.utc))),
                           pa.timestamp("us", "UTC")),
        "dec9": pa.array(col(n, maybe(0.1, lambda i: decimal.Decimal(R.randint(-10**9 + 1, 10**9 - 1)).scaleb(-2))), pa.decimal128(9, 2)),
        "dec38": pa.array(col(n, maybe(0.1, lambda i: decimal.Decimal(R.choice([10**38 - 1, -(10**38 - 1), R.randint(-10**38 + 1, 10**38 - 1)])).scaleb(-10))), pa.decimal128(38, 10)),
        "dec18_0": pa.array(col(n, maybe(0.1, lambda i: decimal.Decimal(R.randint(-10**18 + 1, 10**18 - 1)))), pa.decimal128(18, 0)),
        "list_i": pa.array(col(n, maybe(0.1, lambda i: [None if R.random() < 0.1 else R.randint(-5, 5) for _ in range(R.choice([0, 0, 1, 3, 20]))])), pa.list_(pa.int32())),
        "list_s": pa.array(col(n, maybe(0.1, lambda i: [words(0) for _ in range(R.randint(0, 4))])), pa.list_(pa.string())),
        "map": pa.array(col(n, maybe(0.1, lambda i: [(f"k{j}", None if R.random() < 0.2 else R.random()) for j in range(R.randint(0, 4))])), pa.map_(pa.string(), pa.float64())),
        "st": pa.array(col(n, maybe(0.1, lambda i: {"a": None if R.random() < 0.3 else R.randint(0, 9), "b": words(0),
                                                  "c": {"d": [R.randint(0, 3) for _ in range(R.randint(0, 2))]}})),
                       pa.struct([("a", pa.int64()), ("b", pa.string()), ("c", pa.struct([("d", pa.list_(pa.int16()))]))])),
        "all_null": pa.array([None] * n, pa.int64()),
        "no_null": pa.array(col(n, lambda i: i), pa.int64()),
    }
    types = pa.array(col(n, lambda i: R.randint(0, 2)), pa.int8())
    children = [pa.array(col(n, maybe(0.1, lambda i: R.randint(-99, 99))), pa.int32()),
                pa.array(col(n, maybe(0.1, words)), pa.string()),
                pa.array(col(n, maybe(0.1, lambda i: R.random())), pa.float64())]
    cols["union"] = pa.UnionArray.from_sparse(types, children)
    return pa.table(cols)


def ints(n):
    """Integer patterns aimed at each RLE v1 / v2 sub-encoding (and the run boundaries)."""
    pats = {
        "const": [7] * n,                                                       # long repeat / SHORT_REPEAT runs
        "short_runs": list(itertools.chain.from_iterable([R.randint(-1000, 1000)] * R.randint(3, 10) for _ in range(n)))[:n],
        "asc_step": [5 + 3 * i for i in range(n)],                             # DELTA fixed
        "desc": [10**12 - 7 * i for i in range(n)],
        "asc_var": list(itertools.accumulate(R.randint(0, 50) for _ in range(n))),  # DELTA variable
        "mono_wide": list(itertools.accumulate(R.randint(0, 2**40) for _ in range(n))),
        "patched": [R.randint(0, 100) if R.random() > 0.02 else R.randint(2**40, 2**50) for _ in range(n)],  # PATCHED_BASE
        "patched_neg": [R.randint(-100, 100) if R.random() > 0.03 else -R.randint(2**30, 2**45) for _ in range(n)],
        "random64": [R.randint(-2**63, 2**63 - 1) for _ in range(n)],          # DIRECT 64-bit
        "extremes": [R.choice([-2**63, 2**63 - 1, 0]) for _ in range(n)],
        "small": [R.randint(0, 1) for _ in range(n)],                           # 1-bit DIRECT
        "bits_mix": [R.randint(0, 2**R.choice([1, 2, 4, 8, 11, 16, 24, 30, 33, 40, 48, 56, 63]) - 1) for _ in range(n)],
        "zigzag": [(-1)**i * i for i in range(n)],
        "nulls_runs": [None if (i // 37) % 3 == 0 else i % 11 for i in range(n)],
    }
    t = pa.table({k: pa.array(v, pa.int64()) for k, v in pats.items()})
    t = t.append_column("i32_patched", pa.array([R.randint(0, 1000) if R.random() > 0.01 else 2**30 for _ in range(n)], pa.int32()))
    t = t.append_column("i16_runs", pa.array([(i // 100) % 300 for i in range(n)], pa.int16()))
    t = t.append_column("i8_bytes", pa.array([R.choice([0, 0, 0, 0, -1, 127, -128, R.randint(-128, 127)]) for _ in range(n)], pa.int8()))
    t = t.append_column("bool_runs", pa.array([(i // 13) % 2 == 0 if i % 101 else None for i in range(n)], pa.bool_()))
    return t


def strings(n):
    return pa.table({
        "few": pa.array([R.choice(["red", "green", "blue", None]) for _ in range(n)], pa.string()),
        "many": pa.array([f"v{R.randint(0, n // 2)}" for _ in range(n)], pa.string()),
        "unique": pa.array([f"{i:08d}-{R.getrandbits(64):x}" for i in range(n)], pa.string()),
        "empty_or_null": pa.array([R.choice(["", None]) for _ in range(n)], pa.string()),
        "long": pa.array([("abc" * R.randint(0, 3000)) for _ in range(n // 50)] + [None] * (n - n // 50), pa.string()),
    })


written = []
SMALL = "--small" in sys.argv[2:]
# Kept in the repository: expected tables compressed.
IPC = ipc.IpcWriteOptions(compression="zstd") if SMALL else ipc.IpcWriteOptions()


def write(name, table, **kw):
    path = os.path.join(out, name + ".orc")
    orc.write_table(table, path, **kw)
    try:
        back = orc.read_table(path)
    except pa.ArrowInvalid as e:  # pyarrow cannot read it back: the source table is the expected result
        with ipc.new_file(os.path.join(out, name + ".source.arrow"), table.schema, options=IPC) as w:
            w.write_table(table)
        written.append(f"{name}.orc rows={table.num_rows} kw={kw} PYARROW_READ_FAILS: {e}")
        return
    with ipc.new_file(os.path.join(out, name + ".arrow"), back.schema, options=IPC) as w:
        w.write_table(back)
    def same_column(a, b):
        if pa.types.is_union(a.type):
            return b.to_pylist() == a.to_pylist()
        b = b.cast(a.type, safe=False) if b.type != a.type else b
        if b.equals(a):
            return True
        if pa.types.is_floating(a.type):  # NaN != NaN: compare the bits
            return all(x == y or (x != x and y != y) for x, y in zip(a.to_pylist(), b.to_pylist()))
        return False
    same = all(same_column(a, b) for a, b in zip(table.columns, back.columns))
    if not same or back.schema != table.schema and not SMALL:
        with ipc.new_file(os.path.join(out, name + ".source.arrow"), table.schema) as w:
            w.write_table(table)
    f = orc.ORCFile(path)
    written.append(f"{name}.orc rows={table.num_rows} stripes={f.nstripes} kw={kw} roundtrip_equal={same}")


if SMALL:
    W, I, S = wide(1500), ints(4000), strings(3000)
    write("wide_v0.11_zlib", W, file_version="0.11", compression="ZLIB", stripe_size=16 * 1024, batch_size=100, row_index_stride=1000,
          dictionary_key_size_threshold=0.5)
    write("wide_v0.12_snappy", W, compression="SNAPPY", stripe_size=64 * 1024, row_index_stride=1000, dictionary_key_size_threshold=0.5)
    write("wide_v0.12_uncompressed", W.take(list(range(300))), compression="UNCOMPRESSED")
    for ver in ["0.11", "0.12"]:
        write(f"ints_v{ver}", I, file_version=ver, compression="ZSTD")
        write(f"strings_v{ver}_dict1.0", S, file_version=ver, compression="ZLIB", dictionary_key_size_threshold=1.0)
    write("strings_v0.12_dict0.0", S, compression="ZLIB", dictionary_key_size_threshold=0.0)
    write("empty_rows", W.slice(0, 0), compression="ZLIB")
    write("one_row", W.take([5]), compression="ZSTD")
    write("all_null_rows", pa.table({c.name: pa.nulls(100, c.type) for c in W.schema}), compression="ZLIB")
    # A struct without fields (pyarrow reads it with its nulls; Arrow C# has no such struct: read as nulls).
    write("empty_struct", pa.table({"e": pa.array([{}, None, {}], pa.struct([])), "x": pa.array([1, 2, 3], pa.int64())}), compression="ZLIB")
else:
    W, I, S = wide(20000), ints(30000), strings(30000)
for ver in ([] if SMALL else ["0.11", "0.12"]):
    for comp in ["UNCOMPRESSED", "ZLIB", "SNAPPY", "LZ4", "ZSTD"]:
        write(f"wide_v{ver}_{comp.lower()}", W, file_version=ver, compression=comp, compression_block_size=65536,
              stripe_size=256 * 1024, row_index_stride=1000, batch_size=777, dictionary_key_size_threshold=0.5)
    write(f"ints_v{ver}", I, file_version=ver, compression="ZSTD", stripe_size=200 * 1024, compression_block_size=131072)
    for th in [0.0, 0.3, 1.0]:
        write(f"strings_v{ver}_dict{th}", S, file_version=ver, compression="ZLIB", dictionary_key_size_threshold=th,
              stripe_size=512 * 1024)
if not SMALL:
    write("wide_one_stripe_bigblock", W, compression="ZLIB", compression_block_size=1 << 20, stripe_size=1 << 30,
          compression_strategy="COMPRESSION")
    write("wide_tinyblock", W.take(list(range(3000))), compression="SNAPPY", compression_block_size=65536, stripe_size=64 * 1024)
    write("wide_bloom", W, compression="ZSTD", bloom_filter_columns=[5, 9, 11, 12, 14],
          bloom_filter_fpp=0.01, row_index_stride=500)
    write("empty_rows", W.slice(0, 0), compression="ZLIB")
    write("one_row", W.take([5]), compression="ZSTD")
    write("all_null_rows", pa.table({c.name: pa.nulls(1000, c.type) for c in W.schema}), compression="ZLIB")
FAR = [dt.datetime(1, 1, 1), dt.datetime(9999, 12, 31, 23, 59, 59, 999999), dt.datetime(1582, 10, 4),
       dt.datetime(1582, 10, 15), dt.datetime(1000, 6, 1, 12, 0, 0, 123456), None]
write("ts_far", pa.table({"ts": pa.array(FAR, pa.timestamp("us")),
                          "date": pa.array([dt.date(1, 1, 1), dt.date(9999, 12, 31), dt.date(1582, 10, 4),
                                            dt.date(1582, 10, 15), dt.date(1000, 6, 1), None], pa.date32())}), compression="ZLIB")
if not SMALL:
    write("many_stripes", I.slice(0, 20000), compression="ZLIB", stripe_size=8 * 1024, file_version="0.12")
open(os.path.join(out, "MANIFEST.txt"), "w").write(f"pyarrow {pa.__version__}\n" + "\n".join(written) + "\n")
print("\n".join(written))
