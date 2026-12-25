# The Snappy blocks of Parquet files, as their writers stored them: for each file and column, a file of blocks, each a
# 4-byte length and the raw Snappy data of one page (the compressed part of a version 2 page).
#   snappy_pages.py <out dir> <row groups> <columns, comma separated> <label>=<file.parquet> ...
import struct, sys
import pyarrow.parquet as pq


def varint(b, p):
    v = s = 0
    while True:
        x = b[p]; p += 1
        v |= (x & 0x7F) << s; s += 7
        if x < 0x80: return v, p


def value(b, p, t):
    """One value of the Thrift compact protocol: (value, next position)."""
    if t in (1, 2): return t == 1, p
    if t == 3: return b[p], p + 1
    if t in (4, 5, 6):
        v, p = varint(b, p)
        return (v >> 1) ^ -(v & 1), p
    if t == 7: return None, p + 8
    if t == 8:
        n, p = varint(b, p)
        return None, p + n
    if t in (9, 10):
        head = b[p]; p += 1
        n = head >> 4
        if n == 15: n, p = varint(b, p)
        for _ in range(n):
            if head & 15 in (1, 2): p += 1 # a bool in a list is a byte
            else: _, p = value(b, p, head & 15)
        return None, p
    if t == 12: return struct_(b, p)
    raise ValueError(f"thrift type {t}")


def struct_(b, p):
    fields, last = {}, 0
    while True:
        head = b[p]; p += 1
        if head == 0: return fields, p
        if head >> 4: last += head >> 4
        else:
            v, p = varint(b, p)
            last = (v >> 1) ^ -(v & 1)
        fields[last], p = value(b, p, head & 15)


out, groups, columns = sys.argv[1], int(sys.argv[2]), sys.argv[3].split(",")
for spec in sys.argv[4:]:
    label, path = spec.split("=", 1)
    meta = pq.ParquetFile(path).metadata
    with open(path, "rb") as f:
        for name in columns:
            blocks, plain = [], 0
            for g in range(min(groups, meta.num_row_groups)):
                rg = meta.row_group(g)
                c = next(rg.column(i) for i in range(rg.num_columns) if rg.column(i).path_in_schema == name)
                if c.compression != "SNAPPY": raise ValueError(f"{path}: {name} is {c.compression}")
                start = c.dictionary_page_offset if c.has_dictionary_page and c.dictionary_page_offset else c.data_page_offset
                f.seek(start)
                chunk = f.read(c.total_compressed_size)
                p = 0
                while p < len(chunk):
                    header, p = struct_(chunk, p)
                    body = chunk[p:p + header[3]]; p += header[3]
                    whole = header[2]
                    if header[1] == 3: # a version 2 page: its levels are stored as they are
                        v2 = header[8]
                        if v2.get(7) is False: continue
                        levels = v2[5] + v2[6]
                        body, whole = body[levels:], whole - levels
                    elif header[1] not in (0, 2): continue
                    if not body: continue
                    if varint(body, 0)[0] != whole: raise ValueError(f"{path}: {name}: a page of {whole} bytes says {varint(body, 0)[0]}")
                    blocks.append(body); plain += whole
            with open(f"{out}/{label}.{name}.snappy", "wb") as o:
                for b in blocks: o.write(struct.pack("<I", len(b))); o.write(b)
            print(f"{label}.{name}: {len(blocks)} pages, {sum(map(len, blocks))} -> {plain} bytes")
