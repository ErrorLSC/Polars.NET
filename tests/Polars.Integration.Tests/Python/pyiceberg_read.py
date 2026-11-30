"""Reads an Iceberg table by its metadata file with pyiceberg 0.12 (StaticTable) for the integration tests.

Usage: python -I pyiceberg_read.py <metadata file> [row filter]. Prints one JSON line: {"rows": [...]}, each row a JSON
object (values made JSON: dates and times ISO, decimals and binary as strings), sorted by their text.
"""
import base64
import datetime
import decimal
import json
import sys

from pyiceberg.table import StaticTable

table = StaticTable.from_metadata(sys.argv[1])
scan = table.scan(row_filter=sys.argv[2]) if len(sys.argv) > 2 else table.scan()


def plain(v):
    if isinstance(v, (datetime.date, datetime.datetime, datetime.time)):
        return v.isoformat()
    if isinstance(v, decimal.Decimal):
        return str(v)
    if isinstance(v, bytes):
        return base64.b64encode(v).decode()
    if isinstance(v, dict):
        return {k: plain(x) for k, x in v.items()}
    if isinstance(v, list):
        return [plain(x) for x in v]
    if isinstance(v, tuple):
        return [plain(x) for x in v]
    return v


rows = sorted(json.dumps(plain(r), sort_keys=True) for r in scan.to_arrow().to_pylist())
print(json.dumps({"rows": rows}))
