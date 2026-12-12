# Item 7c: parse_json.jsonl from gen_parse_json.py's output (pyarrow reads the raw variant bytes).
import os, sys, json, glob
import pyarrow.parquet as pq
OUT = sys.argv[1]
rows = json.load(open(os.path.join(OUT, "rows.json")))
t = pq.read_table(glob.glob(os.path.join(OUT, "pj.parquet", "*.parquet"))[0])
got = {r["j"]: (r["v"]["metadata"].hex(), r["v"]["value"].hex()) for r in t.to_pylist()}
with open(os.path.join(OUT, "parse_json.jsonl"), "w") as f:
    for c, ok in rows:
        f.write(json.dumps({"json": c, "metadata": got[c][0], "value": got[c][1]} if ok is True else {"json": c, "error": ok}) + "\n")
