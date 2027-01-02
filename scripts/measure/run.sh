#!/usr/bin/env bash
# Times the managed engine (Inazuma, Release, JIT) over tables in memory; no path in here needs editing.
#   run.sh data                    makes the tables (once; about 900 MB)
#   run.sh build                   builds the harness against the working tree
#   run.sh aot                     builds it with Native AOT too (beside the other; time with AOT=1)
#   run.sh time <li|syn> [name]    times the cases (li: TPC-H Q1, Q6 and parts; syn: groups, sorts) whose name contains [name]
#   run.sh time ord [name]         a table whose file says the order of its rows: plans with their Sort and without it, the order checked
#                                  CONSUME=keep|sum|sizes: the result's batches held to the end, a column of each added up, or their
#                                  sizes printed (unset: dropped as they come); ROW_GROUPS=<rows>: the table written again in row
#                                  groups of that size and read; FILE=<path>: another Parquet file read (the cases of rows alone)
#   run.sh time end [name]         the last rows of the file of `time ord` (run that first), its rows turned round, and its order asked for the other
#                                  way round: the engine, beside a reader told by hand to read from the end; with the ledger's peak
#   run.sh time parts [name]       the file of `time ord` (run that first) cut into several, each saying its order, the table opened anew by every run:
#                                  small queries, and what its order is of use to; PARTS=1,16,64 files, FILEROWS=0,2000 rows each (0: all rows shared
#                                  out); FOOTERS=1: the footers of all files read before the query is planned
#   run.sh time mj [name]          lineitem joined with orders by the order key, both files saying that order: hashed and merged
#                                  (one plan; EngineOptions.Merge alone differs), from the files and from memory, with the ledger's peak
#                                  OPPOSITE=1 (here and for mjs): the right table stored in the descending order of the key
#   run.sh time mjs [shape]        two tables of ROWS rows held in memory in the order of their key, joined by it: hashed and merged, in turn in one
#                                  process, the median of five; shape: fk (two left rows a key, a right one), rev (the other way round), sparse (a left
#                                  row for every 16th right key), hot (keys of 3000 rows on both sides: ROWS=60000), str (fk, the key a string), filter
#                                  (fk, each side behind a filter that keeps every row), nested (fk joined with the right table once more), check (fk,
#                                  the order checked), left (a left join, every other right key missing), strlong (fk, the key a string of 24 bytes), two
#                                  (fk, a number and a string of two digits as the key), i64n2 (fk, two numbers as the key, the second null in every
#                                  sixteenth row), hotw (hot, with two more columns of each side read, one a string); KEYROWS: the rows of a key of hot
#                                  (3000); ARM=hashed|merged: that way alone (prof mjs <shape>: its profile, from when the tables are held); AHEAD,
#                                  ABYTES, RUNPAIRS: EngineOptions.MergeAhead, AheadBytes and RunPairs; of filter: KEEP=<percent> of the rows kept, here
#                                  and there, KEEPV=<v> those of a value below v of VMOD (10007) values, DROP=<v> all but those of one value,
#                                  KEEPKEY=<percent> the first so many by the key (else every row); WIDE=1: two columns more of each side, one a
#                                  string (ROWS=4000000); BATCH: the rows of the tables' batches (65536); VIEWS=1: the tables' strings as views, not with offsets
#   run.sh time big                 tables made as they are read, ROWS left rows joined with half as many right ones, once: MERGE=1 merged,
#                                  else hashed; MEM=<limit> the memory the run may take (1G: the hashed join of 100M rows is killed)
#                                  GROUP=<rows a key>: ROWS rows grouped by their key instead (a count, a sum, the greatest of each), the groups
#                                  counted and added up; GROUPED=1 as the rows come, else hashed; SORTED=1: the groups sorted by the key and read
#                                  HELD=1: the table made first and held in memory, the fastest of three runs (for timing: `time grp`)
#   run.sh time linq [name]        the facade (api/Kaminari): ROWS (2000000) objects in a list, the rows of LINQ queries over them asked for, each
#                                  beside LINQ to Objects over the same list; every thread; the JIT alone (no such cases in the AOT build)
#   run.sh time scan [name]        the same facade over files: ROWS (2000000) rows in four files of each format (written on the first run, under
#                                  $INAZUMA_BENCH), Query.Scan... and a few queries; every thread, opened anew by every run; the JIT alone; WIDE=1: files of longs, read into ints
#   run.sh time grp [kind]         ROWS rows held in memory in the order of their key, GROUP rows a key ("1,4,1000"), grouped by it as the rows
#                                  come; HASHED=1: hashed too, in turn in one process; the median of five; kind: i64, check (their order checked),
#                                  i64n (with nulls), f64, str, strlong, fsb (16 bytes), two (a number and a string), dec, dict, dictu (a dictionary
#                                  out of order), mixed (a key of 200000 rows, then as many rows of keys of GROUP rows, and so on), file (the sorted
#                                  lineitem of `time ord`, from its file, by the order key); ARM=hashed|as: that way alone (prof grp <kind>: its
#                                  profile, from when the table is held); BATCH: the rows of the table's batches (65536); FILTER=1: behind a filter
#                                  that keeps every row; GROUPROWS, AHEAD, ABYTES: EngineOptions.GroupRows, GroupAhead and AheadBytes
#   run.sh time tpch [query]       every TPC-H text of $INAZUMA_BENCH/tpch-sql over the Parquet tables of TPCH_DATA (SF1's by
#                                  default) held in memory; [query] plan: with its plan; TPCH_OUT: writes the rows instead;
#                                  FILES=1: from the files instead of memory; AB=keytests: in one process, in turn, without
#                                  and with what joins tell the files' readers of their keys (the medians of both)
#                                  ANEW=1 (with FILES=1; time sql too): not run, but planned over files opened anew, the footers and samples of the
#                                  optimizer with it; with plan: the plans, to compare
#                                  FORMAT=orc|ipc|avro|csv|json (time sql too; ORC=1: orc): the folder's files of that format instead, always from the
#                                  files; all but ORC's are written beside the Parquet files on the first run (csv, json: read in the types of those)
#   run.sh time sql [text]         the queries of the file QUERIES, one a line (those that contain [text]), over the Parquet files of the folder TABLES, each a
#                                  table of its name, held in memory (FILES=1: from the files), in the order its file says (ORDER=<columns>: in that of those it has); NONULL=1: its columns without a null declared so; MERGE=0: no join merges its sides; AHEAD, ABYTES: EngineOptions.MergeAhead and AheadBytes; T, SECS and plan as for tpch; ALLOC=1 (tpch too):
#                                  what a run allocates on the managed heap; MEMLIMIT=<MiB>, SPILLDIR: what the process may hold before rows go to files, and where
#                                  (-1: they never do); ONCE=1: each query once, with the peak of its data and the runs it wrote (MEM: what the system lets it have)
#   run.sh time snappy [pages]    the Snappy decoder alone over the pages three writers stored (ours, DuckDB, Polars; made on the
#                                  first run, ours from the file of `time ord`: run that first), beside Snappier's and, on the JIT
#                                  only, any class Snappy* dropped into $INAZUMA_BENCH/src; DEC: the decoders named so; PASSES: so
#                                  many passes (under perf stat)
#   run.sh time nest <kind>        lists and maps (the tables of `run.sh nest-data`), kernels alone, block by block, each arm in turn in one process (T: "1,16"):
#                                  carry (a list column through a filter and into batches, and read out of a sort: Arrow's running offsets against a
#                                  start and an end a row; KEEP=<percent>, ITEMS=<items a list>: lists made here), map (sum(m['k3']) behind a filter;
#                                  KEEP, ENTRIES=64; with the engine's own kernels beside), mapq (that query whole on the engine, the rows kept compacted first
#                                  against the default for lists and maps, a b b a), items (l.Count(p), l.Any(p), l.Where(p) whole on the engine, by the rows of a block: BLOCKS=2048,256,64; ITEMS; MITEMS: EngineOptions.MorselItems, several in turn; SORT=<column>: the rows out of a sort by it; JOIN=1: out of a merged join), sum (sum(list_sum(l)); ITEMS), key (GROUP BY m: the map as bytes that keep its order, grouped,
#                                  beside a string of those bytes; ENTRIES=64, KEYB: the rows encoded at once); ARM: the arms named so alone; ROUNDS
#                                  vectors (the nearest of ROWS (100000) vectors of DIMS (768) floats to one written out, in SQL, beside .NET's kernel alone; made here; ONLY: the queries whose name contains it)
#   run.sh tpcds <rows|time|plan> [Q1,Q2]    TPC-DS in LINQ (the queries of the tests) beside DuckDB's texts of it in SQL, both on this engine over the same files (TPCDS_DATA, the
#                                  tests' by default): rows: LINQ's against DuckDB's; time: in turn, planned anew by every run (SECS a query); plan: the plans written to OUT.
#                                  ONLY=linq|sql: `time` runs that one alone; PROF=1: with perf, its report behind the times
#                                  BUILD=1 builds it first; REPO, WORK: another working tree, and a folder of its own to build it in; the JIT alone
#   run.sh click-data <hits.parquet> [rows]    ClickBench's table from its file (https://datasets.clickhouse.com/hits_compatible/hits.parquet), the first rows of it (20000000; 0: all),
#                                  under $INAZUMA_BENCH/data/click-<rows>, and its 43 queries, fetched; then ROWS=<rows> run.sh click duck|polars|engine [qNN]: their times
#                                  (engine: `time sql` over the files, with its variables)
#   run.sh nest-data               makes those tables with DuckDB (once; 700 MB)
#   run.sh duck-nest               what `time nest` times, on Python DuckDB (T: one number of threads)
#   run.sh prof <li|syn|tpch|grp|mjs> <name>    where the time goes (perf, with JIT names; AOT=1: of the Native AOT build)
#   run.sh polars [name]           the same queries on Python Polars, both engines (POLARS_MAX_THREADS)
#   run.sh polars group            what `time grp i64` times, with the same ROWS and GROUP (POLARS_MAX_THREADS=1 beside T=1)
#   run.sh polars join             what `time mjs fk` times (SHAPE=rev|str|hot|wide: `mjs rev`, `str`, `hot` with KEYROWS, `WIDE=1 mjs fk`), with the
#                                  same ROWS, the tables flagged sorted and not
#   run.sh polars-sql [query ...]  the texts of $INAZUMA_BENCH/tpch-sql on Python Polars' SQL over the files of TPCH_DATA, both engines
#   run.sh duck                    the same on Python DuckDB (T: one number of threads)
# Environment: AOT=1 times the Native AOT build; ISA=<set> (with aot and AOT=1) one built for that instruction set; T threads ("1,2,4,8,16"), B block rows, M morsel rows, A groups a thread
# keeps apart; CPUS pins (e.g. 3,11 with T=1); INAZUMA_BENCH the working directory; BENCH_PYTHON a Python with polars,
# DUCK_PYTHON one with duckdb and pyarrow.
set -euo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
repo=$(cd "$here/../.." && pwd)
work=${INAZUMA_BENCH:-$HOME/.cache/seseragi/inazuma-bench}
python=${BENCH_PYTHON:-$HOME/.cache/seseragi/polars22-venv/bin/python}
export TPCH_DATA=${TPCH_DATA:-$repo/Polars.Benchmarks/Data/tpch-sf1}
mkdir -p "$work/data" "$work/src"
# What dotnet and its build nodes leave in the temporary directory goes with this run.
scratch=$(mktemp -d "${TMPDIR:-/tmp}/bench.XXXXXX"); trap 'rm -rf "${scratch:?}"' EXIT; export TMPDIR="$scratch" MSBUILDDISABLENODEREUSE=1
aot=aot${ISA:+-$ISA}
limited() { systemd-run --user --scope -q -p MemoryMax="${MEM:-12G}" -p MemorySwapMax=0 "$@"; }
pin=(); [ -n "${CPUS:-}" ] && pin=(taskset -c "$CPUS")
command=${1:-}; shift || true
case "$command" in
    data) limited timeout 5m "$python" -I "$here/gen.py" "$work/data" "$repo" ;;
    build)
        cp "$here/bench.csproj" "$here"/*.cs "$work/src/"
        limited timeout 10m dotnet build "$work/src/bench.csproj" -c Release -o "$work/bin" -p:Repo="$repo" -v q -nologo || { rm -f "$work/bin/Inazuma.Tests.dll"; exit 1; } ;; # never time an old build
    aot)
        # Sources (and obj) of its own for each instruction set: the native compiler does not run again for a changed property.
        mkdir -p "$work/src-$aot"; cp "$here/bench.csproj" "$here"/*.cs "$work/src-$aot/"
        limited timeout 10m dotnet publish "$work/src-$aot/bench.csproj" -c Release -r linux-x64 -o "$work/$aot" -p:Repo="$repo" -p:Aot=true ${ISA:+-p:IlcInstructionSet="$ISA"} -v q -nologo || { rm -f "$work/$aot/Inazuma.Tests"; exit 1; } ;;
    time)
        run=(dotnet "$work/bin/Inazuma.Tests.dll"); [ -n "${AOT:-}" ] && run=("$work/$aot/Inazuma.Tests")
        if [ "${1:-}" = snappy ] && [ ! -d "$work/data/snappy" ]; then
            mkdir -p "$work/data/snappy.new"
            [ -f "$work/data/lineitem-polars.parquet" ] || limited timeout 3m "$python" -I -c 'import polars, sys; polars.read_parquet(sys.argv[1]).write_parquet(sys.argv[2], compression="snappy", row_group_size=122880)' "$TPCH_DATA/lineitem.parquet" "$work/data/lineitem-polars.parquet"
            ours=(); if [ -f "$work/data/lineitem-sorted.parquet" ]; then ours=("ours=$work/data/lineitem-sorted.parquet"); else echo "no pages of our own writer: run 'time ord' once, delete $work/data/snappy and run this again" >&2; fi
            limited timeout 3m "$python" -I "$here/snappy_pages.py" "$work/data/snappy.new" 8 l_orderkey,l_partkey,l_suppkey,l_quantity,l_extendedprice,l_shipdate,l_comment \
                "${ours[@]}" "duckdb=$TPCH_DATA/lineitem.parquet" "polars=$work/data/lineitem-polars.parquet"
            mv "$work/data/snappy.new" "$work/data/snappy"
        fi
        limited timeout "${LIMIT:-10m}" "${pin[@]}" "${run[@]}" "$work/data" "$@" ;;
    prof)
        run=(dotnet "$work/bin/Inazuma.Tests.dll"); [ -n "${AOT:-}" ] && run=("$work/$aot/Inazuma.Tests")
        # grp, mjs: the samples from when its tables are held on (the harness says when), not after a time that fits no table
        from=(-D 4500); if [ "${1:-}" = grp ] || [ "${1:-}" = mjs ]; then rm -f "$work/perf.ctl"; mkfifo "$work/perf.ctl"; export PERF_CTL="$work/perf.ctl"; from=(-D -1 --control="fifo:$work/perf.ctl"); fi
        # (TMPDIR as perf knows it: the runtime writes its map of the JIT's code where TMPDIR says, perf reads /tmp.)
        limited env TMPDIR=/tmp T="${T:-1}" SECS="${SECS:-6}" DOTNET_PerfMapEnabled=1 DOTNET_EnableWriteXorExecute=0 timeout 2m "${pin[@]}" \
            perf record -q -F 1000 "${from[@]}" -o "$work/perf.data" "${run[@]}" "$work/data" "$@"
        perf report -i "$work/perf.data" --no-children --percent-limit 1 2>/dev/null | sed '/^#/d;/^$/d' | cut -c1-220
        # (The runtime writes its map for perf to /tmp itself: those of processes that are gone.)
        for map in /tmp/perf-*.map /tmp/jit-*.dump; do pid=${map##*-}; pid=${pid%%.*}; [ -e "$map" ] && [ ! -d "/proc/$pid" ] && rm -f "$map"; done ;;
    tpcds)
        folder="${WORK:-$work/tpcds}"
        if [ -n "${BUILD:-}" ] || [ ! -f "$folder/bin/Kaminari.Tests.dll" ]; then
            mkdir -p "$folder/src"; cp "$here"/tpcds/* "$folder/src/"
            limited timeout 10m dotnet build "$folder/src/tpcds.csproj" -c Release -o "$folder/bin" -p:Repo="${REPO:-$repo}" -v q -nologo || { rm -f "$folder/bin/Kaminari.Tests.dll"; exit 1; }
        fi
        prof=(); [ -n "${PROF:-}" ] && prof=(env TMPDIR=/tmp DOTNET_PerfMapEnabled=1 DOTNET_EnableWriteXorExecute=0 perf record -q -F 500 -D 5000 -o "$work/perf.data")
        TPCDS_DATA="${TPCDS_DATA:-$repo/tests/Polars.Tpcds.Tests/Data}" TPCDS_TEXTS="$repo/tests/Polars.CSharp.Linq.Tests/Sql/Tpcds" limited timeout "${LIMIT:-20m}" "${pin[@]}" "${prof[@]}" dotnet "$folder/bin/Kaminari.Tests.dll" "$@"
        [ -z "${PROF:-}" ] || { perf report -i "$work/perf.data" --no-children --percent-limit 0.7 2>/dev/null | sed '/^#/d;/^$/d' | cut -c1-220; rm -f "/tmp/perf-"*.map; } ;;
    polars) limited timeout 10m "$python" -I "$here/polars_bench.py" "$work/data" "$@" ;;
    polars-sql) limited timeout 10m "$python" -I "$here/polars_sql.py" "$TPCH_DATA" "$work/tpch-sql" "$@" ;;
    click-data)
        folder="$work/data/click-${2:-20000000}"; mkdir -p "$folder"; duck="${DUCK_PYTHON:-$HOME/.cache/seseragi/engines-venv/bin/python}"
        for engine in duckdb-parquet polars; do curl -sSfL "https://raw.githubusercontent.com/ClickHouse/ClickBench/main/$engine/queries.sql" -o "$folder/$engine.sql"; done
        limited timeout 20m "$duck" -I "$here/click.py" queries "$folder/duckdb-parquet.sql" "$folder/polars.sql" "$folder"
        limited timeout 20m "$duck" -I "$here/click.py" data "$1" "$folder" "${2:-20000000}" ;;
    click)
        folder="$work/data/click-${ROWS:-20000000}"
        case "$1" in
            duck) limited timeout 30m "${DUCK_PYTHON:-$HOME/.cache/seseragi/engines-venv/bin/python}" -I "$here/click.py" duck "$folder" "${SECS:-1}" ;;
            polars) limited timeout 30m "$python" -I "$here/click.py" polars "$folder" "${SECS:-1}" ;;
            engine) shift; LIMIT=30m QUERIES="$folder/click.sql" TABLES="$folder" FILES=1 T="${T:-16}" timeout 30m "$0" time sql "$@" ;;
        esac ;;
    nest-data) limited timeout 5m "${DUCK_PYTHON:-$HOME/.cache/seseragi/engines-venv/bin/python}" -I "$here/nest_gen.py" "$work/data" ;;
    duck-nest) limited timeout 8m "${DUCK_PYTHON:-$HOME/.cache/seseragi/engines-venv/bin/python}" -I "$here/nest_duck.py" "$work/data" "${T:-$(nproc)}" ;;
    duck) limited timeout 10m "${DUCK_PYTHON:-$HOME/.cache/seseragi/engines-venv/bin/python}" -I "$here/duckdb_bench.py" "$work/data" "${T:-$(nproc)}" ;;
    *) sed -n '2,/^set -euo/p' "${BASH_SOURCE[0]}" | sed '$d'; exit 2 ;;
esac
