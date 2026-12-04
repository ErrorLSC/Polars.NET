"""P0: read every Apache ORC example with pyarrow; write the expected table as Arrow IPC and print the Arrow schema.

Usage: python -I oracle_examples.py EXAMPLES_DIR OUT_DIR
"""
import sys, os, glob, traceback
import pyarrow as pa, pyarrow.orc as orc, pyarrow.ipc as ipc

src, out = sys.argv[1], sys.argv[2]
os.makedirs(out, exist_ok=True)
for path in sorted(glob.glob(os.path.join(src, "**", "*.orc"), recursive=True)):
    name = os.path.relpath(path, src).replace("/", "__")
    try:
        f = orc.ORCFile(path)
        info = (f"rows {f.nrows} stripes {f.nstripes} version {f.file_version} compression {f.compression} "
                f"block {f.compression_size} writer {f.writer} writer_version {f.writer_version} "
                f"software {f.software_version} row_index_stride {f.row_index_stride}")
        t = f.read()
        with ipc.new_file(os.path.join(out, name[:-4] + ".arrow"), t.schema) as w:
            w.write_table(t)
        print(f"OK   {name}: {info}")
        for fld in t.schema:
            print(f"       {fld.name}: {fld.type}{'' if fld.nullable else ' not null'}"
                  f"{' meta ' + str(fld.metadata) if fld.metadata else ''}")
    except Exception as e:
        print(f"FAIL {name}: {type(e).__name__}: {str(e).splitlines()[0][:200]}")
