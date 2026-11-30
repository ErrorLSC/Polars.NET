#!/usr/bin/env bash
# Regression runs in tiers, one test command after another, after a single build.
#
#   scripts/regress.sh quick [filter]   unit tests of the Delta kernel and the Delta tests of the C# and F# APIs (minutes);
#                                       [filter] adds an integration test run, e.g. "FullyQualifiedName~SparkMapColumnTests"
#   scripts/regress.sh delta [filter]   quick, plus the Delta integration tests: Spark interop, kernel on object stores,
#                                       DeltaLakeTests, Unity Catalog, the Iceberg REST catalog, Apache Polaris, file system contract
#                                       (starts containers)
#   scripts/regress.sh full             every test project of the library (Seseragi.Files and the net11 LINQ suite
#                                       included), plus the delta tier's integration tests
#                                       (not: real-cloud, ML, MSSQL, ADBC, LINQ integration, the SQL frontend's
#                                       TPC-DS runs: Category=Sql, about a minute)
#   scripts/regress.sh sql              the SQL frontend: its F# unit tests and the LINQ suite's Category=Sql tests
#                                       (TPC-DS texts parsed, translated and run against DuckDB; small-table cases)
#
# Each step's output goes to $REGRESS_LOG_DIR (default: $TMPDIR/polars-regress); a summary table is printed at the
# end. The exit code is non-zero when a build or a test run failed.
set -u
tier=${1:-quick}
extra=${2:-}
case "$tier" in quick|delta|full|sql) ;; *) echo "usage: $0 quick|delta|full|sql [integration filter]" >&2; exit 2 ;; esac

root=$(cd "$(dirname "$0")/.." && pwd)
cd "$root" || exit 2
logs=${REGRESS_LOG_DIR:-${TMPDIR:-/tmp}/polars-regress}
mkdir -p "$logs"
rm -f "$logs"/*.log "$logs"/failures.txt "$logs"/native-leaks.txt
# Native buffers a test run leaves unreleased fail that run (LeakCheckFramework); which tests made them goes here
# (POLARS_NET_LEAK_STACKS=1 in the environment adds where each was allocated: slower).
export POLARS_NET_LEAK_REPORT="$logs/native-leaks.txt"
# Each test assembly notes here that its leak check ran: a step whose assembly did not note it fails (see test_run).
export POLARS_NET_LEAK_CHECKED="$logs/leak-checked.txt"

summary=()
failed=0

# step NAME COMMAND...: runs the command, logs it, records "name | result | seconds".
step() {
    local name=$1; shift
    local log="$logs/$(echo "$name" | tr ' /=~|' '_____').log"
    local start=$SECONDS
    echo "== $name"
    "$@" >"$log" 2>&1
    local rc=$?
    local result
    result=$(grep -E "^(Passed|Failed)!|Build succeeded|error" "$log" | grep -E "Passed!|Failed!|Build succeeded|[0-9]+ Error" | tail -1 | sed -E 's/ - [^ ]+\.dll.*//; s/^ +//')
    [ -z "$result" ] && result="exit $rc (see $log)"
    if [ $rc -ne 0 ]; then
        failed=1
        result="FAILED: $result"
        grep -E "^\s+Failed [A-Za-z]|Test Assembly Cleanup Failure" "$log" | sed -E 's/^\s+/    /; s/^\[xUnit[^]]*\] +/    /' | head -20 >>"$logs/failures.txt"
    fi
    summary+=("$(printf '%-60s %5ss  %s' "$name" $((SECONDS - start)) "$result")")
}

test_run() { # test_run NAME PROJECT [FILTER]
    local name=$1 project=$2 filter=${3:-}
    rm -f "$POLARS_NET_LEAK_CHECKED"
    if [ -n "$filter" ]; then
        step "$name" dotnet test "$project" --no-build --filter "$filter"
    else
        step "$name" dotnet test "$project" --no-build
    fi
    # The native buffer leak check (LeakCheckFramework) must have run: a framework that fails to load is silently replaced.
    if ! grep -qx "$(basename "$project")" "$POLARS_NET_LEAK_CHECKED" 2>/dev/null; then
        failed=1
        summary+=("$(printf '%-60s %5s   %s' "$name" "" "FAILED: the native buffer leak check did not run")")
    fi
}

integration=tests/Polars.Integration.Tests

if [ "$tier" = sql ]; then
    for p in tests/Polars.FSharp.Tests tests/Polars.CSharp.Linq.Tests; do step "build $(basename "$p")" dotnet build "$p"; done
    if [ $failed -eq 0 ]; then
        test_run "F# SQL" tests/Polars.FSharp.Tests "FullyQualifiedName~Polars.FSharp.Tests.Sql"
        test_run "SQL (LINQ suite)" tests/Polars.CSharp.Linq.Tests "Category=Sql"
    fi
    echo
    echo "Regression (sql) — logs in $logs"
    printf '%s\n' "${summary[@]}"
    [ -s "$logs/failures.txt" ] && cat "$logs/failures.txt"
    exit $failed
fi

# One build of everything the tier runs; every test run after it uses --no-build.
projects=(tests/Seseragi.Lakehouse.Tests tests/Polars.FSharp.Tests tests/Polars.CSharp.Tests)
[ "$tier" != quick ] || [ -n "$extra" ] && projects+=("$integration")
[ "$tier" = full ] && projects+=(tests/Sazanami.Tests tests/Polars.Config.Tests tests/Seseragi.Files.Tests tests/Polars.CSharp.Linq.Tests)
for p in "${projects[@]}"; do step "build $(basename "$p")" dotnet build "$p"; done
if [ $failed -ne 0 ]; then
    printf '%s\n' "${summary[@]}"
    echo "Build failed; no tests run. Logs: $logs"
    exit 1
fi

test_run "Lakehouse" tests/Seseragi.Lakehouse.Tests
if [ "$tier" = full ]; then
    test_run "F# (all)" tests/Polars.FSharp.Tests
    test_run "C# (all)" tests/Polars.CSharp.Tests
    test_run "Sazanami" tests/Sazanami.Tests
    test_run "Seseragi.Files" tests/Seseragi.Files.Tests
    test_run "Config (serial)" tests/Polars.Config.Tests
    test_run "LINQ (net11)" tests/Polars.CSharp.Linq.Tests "Category!=Sql"
else
    test_run "F# Delta" tests/Polars.FSharp.Tests "FullyQualifiedName~Seseragi|FullyQualifiedName~DeltaTests"
    test_run "C# Delta" tests/Polars.CSharp.Tests "FullyQualifiedName~Delta"
fi
[ -n "$extra" ] && test_run "integration: $extra" "$integration" "$extra"

if [ "$tier" != quick ]; then
    test_run "Spark interop" "$integration" "DeltaKernel=Spark"
    test_run "kernel on object stores" "$integration" "DeltaKernel=Cloud"
    test_run "DeltaLakeTests" "$integration" "FullyQualifiedName~DeltaLakeTests"
    test_run "Unity Catalog" "$integration" "FullyQualifiedName~CatalogIntegrationTests"
    test_run "UC managed tables" "$integration" "DeltaKernel=UnityManaged"
    test_run "Iceberg REST catalog" "$integration" "Iceberg=Rest"
    test_run "Iceberg on Polaris" "$integration" "Iceberg=Polaris"
    test_run "Iceberg tables at paths" "$integration" "Iceberg=Path"
    test_run "file system contract" "$integration" "FileSystemContract=Local|FileSystemContract=Cloud"
fi

echo
echo "Regression ($tier) — logs in $logs"
printf '%s\n' "${summary[@]}"
if [ -s "$logs/failures.txt" ]; then
    echo "Failed tests:"
    cat "$logs/failures.txt"
fi
[ -s "$logs/native-leaks.txt" ] && echo "Native buffers leaked: see $logs/native-leaks.txt"
exit $failed
