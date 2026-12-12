"""Shredded variants at nested positions for ShreddedVariantTests: parquet-testing shredded_variant cases' raw
`var` groups (read as plain structs) written by pyarrow 26 at the top level (v), in a struct (s.w), as list elements
(l) and as map values (m), each holding the case's rows; and two groups no Variant layout allows: x (a field of
another name), y (a STRING value), u (a FIXED_LEN_BYTE_ARRAY(16) typed_value without UUID), o (an optional
metadata), t (a shredded field that is a leaf, not a group) and q (a typed_value of one group holding one group: a
LIST of it would hold no repeated group). pyarrow writes no VARIANT annotation: the tests add it to the footer
(ShreddedVariantTests.Annotate) before reading.

Run with pyarrow 26 (~/.cache/seseragi/avro-venv), from this folder:
    python -I nest_cases.py
"""
import pyarrow as pa
import pyarrow.parquet as pq

for case in ["045", "083", "126", "134", "136"]:
    var = pq.read_table(f"../apache/shredded_variant/case-{case}.parquet").sort_by("id").column("var").combine_chunks()
    n = len(var)
    rows = pa.array(range(n), pa.int32())
    table = pa.table({
        "id": rows,
        "v": var,
        "s": pa.StructArray.from_arrays([rows, var], ["n", "w"]),
        "l": pa.ListArray.from_arrays(pa.array(range(n + 1), pa.int32()), var),
        "m": pa.MapArray.from_arrays(pa.array(range(n + 1), pa.int32()), pa.array(["k"] * n), var),
        "x": pa.StructArray.from_arrays([pa.array([b"\x01\x00\x00"] * n), pa.array([b"\x00"] * n), rows],
                                        fields=[pa.field("metadata", pa.binary(), False), pa.field("value", pa.binary(), False), pa.field("extra", pa.int32())]),
        "y": pa.StructArray.from_arrays([pa.array([b"\x01\x00\x00"] * n), pa.array(["text"] * n)],
                                        fields=[pa.field("metadata", pa.binary(), False), pa.field("value", pa.string(), False)]),
        "u": pa.StructArray.from_arrays([pa.array([b"\x01\x00\x00"] * n), pa.array([None] * n, pa.binary()), pa.array([bytes(16)] * n, pa.binary(16))],
                                        fields=[pa.field("metadata", pa.binary(), False), pa.field("value", pa.binary()), pa.field("typed_value", pa.binary(16))]),
        "o": pa.StructArray.from_arrays([pa.array([b"\x01\x00\x00"] * n), pa.array([b"\x00"] * n)],
                                        fields=[pa.field("metadata", pa.binary()), pa.field("value", pa.binary(), False)]),
        "t": pa.StructArray.from_arrays([pa.array([b"\x01\x00\x00"] * n), pa.array([None] * n, pa.binary()),
                                         pa.StructArray.from_arrays([rows], fields=[pa.field("a", pa.int32())])],
                                        fields=[pa.field("metadata", pa.binary(), False), pa.field("value", pa.binary()),
                                                pa.field("typed_value", pa.struct([pa.field("a", pa.int32())]))]),
        "q": pa.StructArray.from_arrays(
            [pa.array([b"\x01\x00\x00"] * n),
             pa.StructArray.from_arrays([pa.StructArray.from_arrays([pa.StructArray.from_arrays([pa.array([b"\x00"] * n)], ["value"])], ["e"])],
                                        fields=[pa.field("a", pa.struct([pa.field("e", pa.struct([pa.field("value", pa.binary())]))]), False)])],
            fields=[pa.field("metadata", pa.binary(), False),
                    pa.field("typed_value", pa.struct([pa.field("a", pa.struct([pa.field("e", pa.struct([pa.field("value", pa.binary())]))]), False)]))]),
    })
    pq.write_table(table, f"nested_case-{case}.parquet", store_schema=False)
    print(case, n, pq.ParquetFile(f"nested_case-{case}.parquet").schema_arrow.field("m").type)

# Two variants in one column: the first well formed (case 134), the second with a value beside a primitive
# typed_value (error case 042): the column fails after one variant was put together (nothing may leak).
ok = pq.read_table("../apache/shredded_variant/case-134.parquet").column("var").combine_chunks()
bad = pq.read_table("../apache/shredded_variant/case-042.parquet").column("var").combine_chunks()
pq.write_table(pa.table({"p": pa.StructArray.from_arrays([ok, bad], ["ok", "bad"])}), "nested_pair.parquet", store_schema=False)
print("pair", pq.ParquetFile("nested_pair.parquet").schema_arrow.field("p").type)
