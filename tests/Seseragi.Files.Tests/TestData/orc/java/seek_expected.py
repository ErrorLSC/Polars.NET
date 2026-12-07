"""The rows pyarrow reads from the ORC files of DIR (SeekFiles.java's), as DIR/seek.arrow (zstd-compressed Arrow IPC).
Every file holds the same rows, whatever its codec and block size: the script checks they read alike.
Usage: python -I seek_expected.py DIR"""
import os, sys
import pyarrow.orc as orc, pyarrow.ipc as ipc

d = sys.argv[1]
names = sorted(n for n in os.listdir(d) if n.endswith(".orc"))
expected = None
for name in names:
    table = orc.read_table(os.path.join(d, name))
    # NaN != NaN: compare the rows as text
    rows = repr(table.to_pylist())
    if expected is None:
        expected = rows
        with ipc.new_file(os.path.join(d, "seek.arrow"), table.schema, options=ipc.IpcWriteOptions(compression="zstd")) as w:
            w.write_table(table)
    elif rows != expected:
        sys.exit(f"{name} reads other rows than {names[0]}")
    print(name, table.num_rows)
