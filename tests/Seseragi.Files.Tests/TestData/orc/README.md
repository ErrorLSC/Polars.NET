ORC test files.

- `pyarrow/`: tables written by pyarrow (ORC C++) with `gen_corpus.py pyarrow --small` (run with pyarrow 26): every
  type pyarrow writes, nulls at several densities, edge values; file versions 0.11 (run-length version 1) and 0.12
  (version 2), codecs, direct and dictionary strings, integers aimed at each run-length sub-encoding. `X.arrow` is the
  table pyarrow reads back from `X.orc` (zstd-compressed Arrow IPC): the expected result. `ts_far.source.arrow` is the
  table written to `ts_far.orc`, whose timestamps (years 1 to 9999) pyarrow cannot read back.
  Without `--small` the script writes the full corpus the opt-in `OrcCorpusTests` read (`SESERAGI_ORC_CORPUS`).
- `apache/`: files of the Apache ORC repository's `examples/` (Apache License 2.0, noted in the repository's `THIRD_PARTY_LICENSES.html`), written by ORC Java and C++ since
  Hive 0.11. `X.arrow` is pyarrow's reading of `X.orc` (`oracle_examples.py EXAMPLES_DIR OUT_DIR`, then zstd-compressed); `X.jsn.gz` is ORC Java's own (the repository's
  `examples/expected/`), for the files pyarrow cannot read (a root that is not a struct, LZO). `corrupt_*`,
  `encrypted_*`, `version1999`, `decimal64_v2` and `zero` are files this reader refuses.
- `fuzz/`: inputs the fuzzer (`tests/Seseragi.Files.Fuzz`, `OrcCases`) found failing with an exception other than
  `OrcFormatException`, kept as regression tests: a struct type without fields, a stream of a column the file does not
  have, an empty stream outside the bytes read, string lengths whose sum wraps around (read out of bounds before).
