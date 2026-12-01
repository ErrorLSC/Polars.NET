"""Prints a Parquet file's schema, one line per column (pyarrow's rendering: physical type, field id, name, logical
type), as one JSON line: {"columns": [...]}.

Usage: python -I parquet_schema.py <file>
"""
import json
import sys

import pyarrow.parquet as pq

schema = str(pq.ParquetFile(sys.argv[1]).schema)
print(json.dumps({"columns": [line.strip().rstrip(";") for line in schema.splitlines()[2:-1]]}))
