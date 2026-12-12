"""ORC dataset fixtures: small multi-stripe files written by pyarrow (ORC C++), each with the table written as Arrow IPC
(`X.arrow`, zstd-compressed: the expected rows, and the source the other formats are written from in the cross-format
tests). Deterministic (seeded).

Usage: python -I gen_datasets.py OUT_DIR   (run with pyarrow 26; the repository keeps OUT_DIR = TestData/orc/datasets)
"""
import sys, os, random, datetime as dt, decimal
import pyarrow as pa, pyarrow.orc as orc, pyarrow.ipc as ipc

out = sys.argv[1]
os.makedirs(out, exist_ok=True)
R = random.Random(20261205)
decimal.getcontext().prec = 60
EPOCH = dt.datetime(1970, 1, 1)


def maybe(i, every, value):
    return None if i % every == 0 else value


def wide(start, n):
    """The types Iceberg tables hold (as Arrow types pyarrow writes to ORC), nulls in each, rows numbered by id."""
    ids = range(start, start + n)
    far = [dt.datetime(1, 1, 1), dt.datetime(9999, 12, 31, 23, 59, 59, 999999), dt.datetime(1600, 2, 29, 12)]
    return pa.table({
        "id": pa.array(ids, pa.int64()),
        "b": pa.array([maybe(i, 7, i % 3 == 0) for i in ids], pa.bool_()),
        "i": pa.array([maybe(i, 5, R.randint(-2**31, 2**31 - 1)) for i in ids], pa.int32()),
        "f": pa.array([maybe(i, 6, R.uniform(-1e6, 1e6)) for i in ids], pa.float32()),
        "d": pa.array([maybe(i, 8, R.gauss(0, 1e9)) for i in ids], pa.float64()),
        "s": pa.array([maybe(i, 5, f"s{i}" + "x" * (i % 4)) for i in ids], pa.string()),
        "bin": pa.array([maybe(i, 9, R.randbytes(i % 20)) for i in ids], pa.binary()),
        "date": pa.array([maybe(i, 4, dt.date(1970, 1, 1) + dt.timedelta(days=R.randint(-30000, 30000))) for i in ids], pa.date32()),
        # microseconds, a few beyond the nanosecond range (years 1 and 9999)
        "ts": pa.array([maybe(i, 10, far[i % 3] if i % 97 == 1 else EPOCH + dt.timedelta(seconds=R.randint(-2 * 10**9, 2 * 10**9), microseconds=R.randint(0, 999999)))
                        for i in ids], pa.timestamp("us")),
        "tstz": pa.array([maybe(i, 11, (EPOCH + dt.timedelta(seconds=R.randint(-2 * 10**9, 2 * 10**9), microseconds=R.randint(0, 999999))).replace(tzinfo=dt.timezone.utc))
                          for i in ids], pa.timestamp("us", "UTC")),
        "dec": pa.array([maybe(i, 12, decimal.Decimal(R.randint(-10**9 + 1, 10**9 - 1)).scaleb(-2)) for i in ids], pa.decimal128(9, 2)),
        "dec38": pa.array([maybe(i, 13, decimal.Decimal(R.randint(-10**38 + 1, 10**38 - 1)).scaleb(-10)) for i in ids], pa.decimal128(38, 10)),
        "l": pa.array([maybe(i, 6, [None if j == 1 else R.randint(-9, 9) for j in range(i % 4)]) for i in ids], pa.list_(pa.int32())),
        "m": pa.array([maybe(i, 7, [(f"k{j}", None if j == 2 else R.random()) for j in range(i % 3)]) for i in ids], pa.map_(pa.string(), pa.float64())),
        "st": pa.array([maybe(i, 8, {"a": maybe(i, 3, i), "b": f"b{i}"}) for i in ids], pa.struct([("a", pa.int64()), ("b", pa.string())])),
    })


def write(name, table, **kw):
    orc.write_table(table, os.path.join(out, name + ".orc"), **kw)
    with pa.OSFile(os.path.join(out, name + ".arrow"), "wb") as sink:
        with ipc.new_file(sink, table.schema, options=ipc.IpcWriteOptions(compression="zstd")) as w:
            w.write_table(table)
    # (not read back: pyarrow refuses the timestamps beyond the nanosecond range)
    print(f"{name}.orc rows={table.num_rows} stripes={orc.ORCFile(os.path.join(out, name + '.orc')).nstripes} kw={kw}")


# Three files of one schema: stripes of 100 rows, of 50 (pyarrow cuts stripes this small only uncompressed: its
# compressed size estimate grows by whole compression blocks), one row (zstd).
write("wide_a", wide(0, 500), stripe_size=1024, batch_size=100, compression="UNCOMPRESSED")
write("wide_b", wide(500, 300), stripe_size=1024, batch_size=50, compression="UNCOMPRESSED")
write("wide_c", wide(800, 1), compression="ZSTD")
# Another file of other columns: id as int32 (a dataset of int64 widens it), s, a column the others lack (snappy).
t = wide(900, 120)
write("other", pa.table({"id": pa.array(range(900, 1020), pa.int32()), "s": t["s"], "extra": pa.array([f"e{i}" for i in range(120)])}),
      compression="SNAPPY")
