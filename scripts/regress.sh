#!/usr/bin/env bash
# Regression runs by group: one build, then the groups in batches, one batch at a time; every test run under memory, CPU
# and time limits. Which groups run beside each other is the script's to know (the table B below), not the caller's: name
# the groups in any order and number, those that get in each other's way are run apart. A second run at the same time is
# refused: it would empty the first one's logs, and take its CPU.
# CPU: all the runs share one cap (a systemd slice, $REGRESS_CPU of the machine), each taking a fair share while
# others run and the whole cap once it runs alone; memory and time are each run's own, so a run past them is the one
# killed. (Before 2026-12-16 each run had its own CPU quota: a run left alone kept to it while the cores idled.)
#
#   scripts/regress.sh [--release] <group|preset>... [int:<filter>]
#
# Unit-test groups (those of a batch in parallel, $REGRESS_JOBS at a time, or as many as the table J says):
#   lakehouse  fsharp  csharp  sazanami  files  config  linq
#   aot (publishes a small app with Native AOT and runs it)
#   config is a preset: config-rest, and config-starved-1..4 (Config's StarvedPoolTests in 4 processes, POLARS_TEST_SHARD)
#   area slices: csharp-delta  fsharp-delta  csharp-iceberg  fsharp-iceberg  (dropped when their whole project runs)
#   sql slices:  fsharp-sql  linq-sql
#   the query compiler's: tpch  tpcds (queries in C#, against DuckDB's results)  conformance (operators against LINQ to Objects)  inazuma (the managed engine)
#   kaminari (the managed engine's LINQ facade, against LINQ to Objects)
# Integration groups (containers: one after another, never in parallel with each other):
#   cloud  deltalake  uc  uc-managed  iceberg-rest  iceberg-polaris  iceberg-path  fs-contract
#   Tests that start Spark are skipped in these (SESERAGI_RUN_SPARK unset). Spark groups (minutes each; AGENTS.md: only
#   with clear evidence the change needs them): delta-spark (DeltaKernel=Spark, UC managed tables), iceberg-spark
#   (Iceberg at paths and through REST, with their Spark comparisons)
#   int:<filter>  a run of the integration tests with that filter, e.g. "int:FullyQualifiedName~SparkMapColumnTests"
# Presets:
#   quick    lakehouse fsharp-delta csharp-delta (minutes)
#   delta    quick + cloud deltalake uc uc-managed fs-contract (Delta's integration tests; no Iceberg, no Spark)
#   iceberg  lakehouse fsharp-iceberg csharp-iceberg + iceberg-rest iceberg-polaris iceberg-path
#   unit     every unit-test group
#   full     unit + every integration group but Spark's
#   spark    delta-spark iceberg-spark (never part of another preset)
#   sql      fsharp-sql linq-sql (the SQL frontend; TPC-DS texts against DuckDB)
#   tpc      tpch tpcds conformance inazuma kaminari (with linq and fsharp after a change of the query compiler)
# --release builds and tests in Release (the native library with the release-local profile, thin LTO).
# --dry-run prints the runs (batch, project, filter) in their order and stops.
#
# A test that fails is run again alone once the batches are done: passing then, it is reported FLAKY (load), not failed.
# Logs go to $REGRESS_LOG_DIR (default: $TMPDIR/polars-regress); a summary table is printed at the end. The exit code
# is non-zero when a build failed, a test failed (also alone), or a test assembly's native leak check did not run.
#
# Durations are results (AGENTS.md): each run's test durations are recorded (~/.cache/polars-regress, per
# configuration, by group and condition: the CPU cap and the other groups of the same batch, which share it; a test or
# group is compared only with its runs under the same condition) and compared with the last run's; tests 3x slower or
# faster, and groups that moved, are listed. A group's time limit is 1.3 times its longest recorded duration under its
# condition (at least 2 minutes, 3 with containers); before its first run beside these groups, its longest beside any;
# without one, 20 minutes.
#
# Limits (environment): REGRESS_JOBS (3), REGRESS_UNIT_MEM (8G), REGRESS_INT_MEM (8G), REGRESS_CPU (the shared cap,
# 1400%: two of the machine's 16 threads left to the rest of it), REGRESS_TIMEOUT (overrides every group's limit). Not
# for performance runs: the cap and the runs beside each other distort timings.
set -u

# One run at a time. (-o: the lock is this script's alone, not of the compiler servers it starts, which outlive it.)
if [ -z "${REGRESS_LOCKED:-}" ] && [[ " $* " != *" --dry-run "* ]]; then
    lock=${XDG_RUNTIME_DIR:-/tmp}/polars-regress.lock
    REGRESS_LOCKED=1 flock -n -o -E 75 "$lock" "$0" "$@"
    rc=$?
    [ $rc -ne 75 ] || echo "Another regress.sh is running: wait for it, or name all the groups in one call (it runs apart what must be)." >&2
    exit $rc
fi

configuration=Debug
dry=0
args=()
for a in "$@"; do
    case "$a" in
        --release) configuration=Release ;;
        --dry-run) dry=1 ;;
        *) args+=("$a") ;;
    esac
done
[ ${#args[@]} -gt 0 ] || { sed -n '2,35p' "$0" | sed 's/^# \{0,1\}//'; exit 2; }

root=$(cd "$(dirname "$0")/.." && pwd)
cd "$root" || exit 2
logs=${REGRESS_LOG_DIR:-${TMPDIR:-/tmp}/polars-regress}
# A temporary directory of its own for everything it runs, removed when it ends: every dotnet invocation leaves a directory
# there, its build nodes sockets and pipes (no nodes are kept for the next build: they would hold sockets in a directory
# that is gone), and a test run that a limit killed its own (the tests keep to one there: Polars.TestSupport/TempRoot).
scratch=$(mktemp -d "${TMPDIR:-/tmp}/regress.XXXXXX") || exit 1
trap 'rm -rf "${scratch:?}"' EXIT
export TMPDIR=$scratch MSBUILDDISABLENODEREUSE=1

jobs=${REGRESS_JOBS:-3}
unit_mem=${REGRESS_UNIT_MEM:-8G}
int_mem=${REGRESS_INT_MEM:-8G}
# The runs' shared CPU cap: one slice for every run of this script (two runs at once share it too). Durations are
# recorded under the name of this mode and cap.
cpu_cap=${REGRESS_CPU:-1400%}
cpu="shared$cpu_cap"
slice=polarsregress.slice
run_timeout=${REGRESS_TIMEOUT:-}
store=${REGRESS_DURATIONS:-$HOME/.cache/polars-regress}
durations="$root/scripts/regress-durations.py"
integration=tests/Polars.Integration.Tests

# group → "lane|project|filter|title"
declare -A G=(
    [lakehouse]="unit|tests/Seseragi.Lakehouse.Tests||Lakehouse"
    [fsharp]="unit|tests/Polars.FSharp.Tests||F# (all)"
    [csharp]="unit|tests/Polars.CSharp.Tests||C# (all)"
    [sazanami]="unit|tests/Sazanami.Tests||Sazanami"
    [aot]="unit|tests/Kaminari.Aot.Tests||Native AOT"
    [files]="unit|tests/Seseragi.Files.Tests||Seseragi.Files"
    [config-rest]="unit|tests/Polars.Config.Tests|FullyQualifiedName!~StarvedPoolTests|Config (serial inside)"
    [config-starved-1]="unit|tests/Polars.Config.Tests|FullyQualifiedName~StarvedPoolTests|Config starved pool 1/4"
    [config-starved-2]="unit|tests/Polars.Config.Tests|FullyQualifiedName~StarvedPoolTests|Config starved pool 2/4"
    [config-starved-3]="unit|tests/Polars.Config.Tests|FullyQualifiedName~StarvedPoolTests|Config starved pool 3/4"
    [config-starved-4]="unit|tests/Polars.Config.Tests|FullyQualifiedName~StarvedPoolTests|Config starved pool 4/4"
    [linq]="unit|tests/Polars.CSharp.Linq.Tests|Category!=Sql|LINQ (net11)"
    [fsharp-delta]="unit|tests/Polars.FSharp.Tests|FullyQualifiedName~Seseragi|FullyQualifiedName~DeltaTests|F# Delta"
    [csharp-delta]="unit|tests/Polars.CSharp.Tests|FullyQualifiedName~Delta|C# Delta"
    [fsharp-iceberg]="unit|tests/Polars.FSharp.Tests|FullyQualifiedName~Iceberg|F# Iceberg"
    [csharp-iceberg]="unit|tests/Polars.CSharp.Tests|FullyQualifiedName~Iceberg|FullyQualifiedName~LakeAsync|C# Iceberg"
    [fsharp-sql]="unit|tests/Polars.FSharp.Tests|FullyQualifiedName~Polars.FSharp.Tests.Sql|F# SQL"
    [linq-sql]="unit|tests/Polars.CSharp.Linq.Tests|Category=Sql|SQL (LINQ suite)"
    [tpch]="unit|tests/Polars.TPCH.Tests||TPC-H"
    [tpcds]="unit|tests/Polars.Tpcds.Tests||TPC-DS"
    [conformance]="unit|tests/Polars.NET.Linq.Conformance.Tests||LINQ conformance"
    [inazuma]="unit|tests/Inazuma.Tests||Inazuma engine"
    [kaminari]="unit|tests/Kaminari.Tests||Kaminari facade"
    [delta-spark]="int|$integration|DeltaKernel=Spark|DeltaKernel=UnityManaged|Delta with Spark"
    [iceberg-spark]="int|$integration|Iceberg=Path|Iceberg=Rest|Iceberg with Spark"
    [cloud]="int|$integration|DeltaKernel=Cloud|kernel on object stores"
    [deltalake]="int|$integration|FullyQualifiedName~DeltaLakeTests|DeltaLakeTests"
    [uc]="int|$integration|FullyQualifiedName~CatalogIntegrationTests|Unity Catalog"
    [uc-managed]="int|$integration|DeltaKernel=UnityManaged|UC managed tables"
    [iceberg-rest]="int|$integration|Iceberg=Rest|Iceberg REST catalog"
    [iceberg-polaris]="int|$integration|Iceberg=Polaris|Iceberg on Polaris"
    [iceberg-path]="int|$integration|Iceberg=Path|Iceberg tables at paths"
    [fs-contract]="int|$integration|FileSystemContract=Local|FileSystemContract=Cloud|file system contract"
)
declare -A P=(
    [quick]="lakehouse fsharp-delta csharp-delta"
    [delta]="lakehouse fsharp-delta csharp-delta cloud deltalake uc uc-managed fs-contract"
    [iceberg]="lakehouse fsharp-iceberg csharp-iceberg iceberg-rest iceberg-polaris iceberg-path"
    [unit]="lakehouse fsharp csharp sazanami files aot config-rest config-starved-1 config-starved-2 config-starved-3 config-starved-4 linq tpch tpcds conformance inazuma kaminari"
    [full]="lakehouse fsharp csharp sazanami files aot config-rest config-starved-1 config-starved-2 config-starved-3 config-starved-4 linq tpch tpcds conformance inazuma kaminari cloud deltalake uc uc-managed iceberg-rest iceberg-polaris iceberg-path fs-contract"
    [sql]="fsharp-sql linq-sql"
    [tpc]="tpch tpcds conformance inazuma kaminari"
    [spark]="delta-spark iceberg-spark"
    [config]="config-rest config-starved-1 config-starved-2 config-starved-3 config-starved-4"
)
# The batch each group runs in, and the order of the batches. Only groups of one batch run beside each other. Measured in
# December 2026: sazanami beside the engine's groups takes 150 s for 80 and runs both into their limits, and 20 times
# slower tests beside aot; the engine's beside linq 380 s for 300; csharp beside files past its limit. Records are kept by
# what ran beside a group: a group moved to another batch starts without comparisons.
batches="kernel engine compiler storage library waiting native integration"
declare -A B=(
    [sazanami]=kernel
    [inazuma]=engine [kaminari]=engine [conformance]=engine
    [linq]=compiler [linq-sql]=compiler [fsharp]=compiler [fsharp-sql]=compiler [tpch]=compiler [tpcds]=compiler
    [files]=storage [lakehouse]=storage
    [csharp]=library [csharp-delta]=library [fsharp-delta]=library [csharp-iceberg]=library [fsharp-iceberg]=library
    [config-rest]=waiting [config-starved-1]=waiting [config-starved-2]=waiting [config-starved-3]=waiting [config-starved-4]=waiting [aot]=native
)
for g in "${!G[@]}"; do
    [[ "${G[$g]}" != int\|* ]] || B[$g]=integration
    [[ " $batches " == *" ${B[$g]:-none} "* ]] || { echo "regress.sh: the group $g is in no batch: add it to the table B." >&2; exit 2; }
done
# The groups of a batch that run at once, where not $REGRESS_JOBS: the config groups mostly sleep, so all five fit beside
# each other. (Native AOT beside them ran into its limit three times: its compiler takes every thread for a while.)
declare -A J=([waiting]=5)
# Memory caps of groups that need more than REGRESS_UNIT_MEM / REGRESS_INT_MEM (measured: Seseragi.Files' large IPC
# batches, then the Parquet ownership test in the same process, throw OutOfMemoryException at 8G, pass at 10G).
declare -A M=([files]=12G)
# Environment of a group's runs: the Spark groups switch the tests that start Spark on.
# The starved-pool tests (about a second a case, one after another: the pool's limits are process-wide) in 4 processes.
declare -A E=([delta-spark]="SESERAGI_RUN_SPARK=1" [iceberg-spark]="SESERAGI_RUN_SPARK=1"
    [config-starved-1]="POLARS_TEST_SHARD=1/4" [config-starved-2]="POLARS_TEST_SHARD=2/4"
    [config-starved-3]="POLARS_TEST_SHARD=3/4" [config-starved-4]="POLARS_TEST_SHARD=4/4")

# The groups asked for, presets expanded, in order, once each; int:<filter> becomes a group of its own.
selected=()
declare -A seen=()
add() { [ -n "${seen[$1]:-}" ] || { seen[$1]=1; selected+=("$1"); }; }
for a in "${args[@]}"; do
    if [ -n "${P[$a]:-}" ]; then for g in ${P[$a]}; do add "$g"; done
    elif [ -n "${G[$a]:-}" ]; then add "$a"
    # The title shows the filter with its '|' as ", ": fields are '|'-separated, and the title is the last one.
    elif [[ "$a" == int:* ]]; then t=${a#int:}; G[$a]="int|$integration|${a#int:}|integration: ${t//|/, }"; B[$a]=integration; add "$a"
    else echo "unknown group or preset: $a" >&2; exit 2
    fi
done
# A slice adds nothing when its whole project runs.
for whole in fsharp csharp; do
    [ -n "${seen[$whole]:-}" ] || continue
    kept=()
    for g in "${selected[@]}"; do [[ "$g" == "$whole"-* ]] || kept+=("$g"); done
    selected=("${kept[@]}")
done

# The groups of a batch among those asked for.
batch() {
    local g
    for g in "${selected[@]}"; do [ "${B[$g]}" != "$1" ] || echo "$g"; done
}

# A group's condition: the CPU cap and the other groups of its batch, which share it (LINQ takes 70 s alone, 100 s
# beside TPC-DS). Durations are recorded and compared by it.
condition() {
    local others
    others=$(batch "${B[$1]}" | grep -vxF -- "$1" | sort | paste -sd, -)
    echo "$cpu with ${others:-nothing else}"
}

field() { local IFS='|'; local -a f; read -r -a f <<<"${G[$1]}"; local n=${#f[@]}
    case $2 in lane) echo "${f[0]}" ;; project) echo "${f[1]}" ;; title) echo "${f[n-1]}" ;;
        filter) local out=; for ((i = 2; i < n - 1; i++)); do out+="${out:+|}${f[i]}"; done; echo "$out" ;; esac; }

if [ $dry -eq 1 ]; then
    for b in $batches; do
        while IFS= read -r g; do printf '%-12s %-26s %-36s %s\n' "$b" "$(field "$g" title)" "$(field "$g" project)" "$(field "$g" filter)"; done < <(batch "$b")
    done
    exit 0
fi

# (Only here: a dry run beside a real one leaves its logs alone.)
mkdir -p "$logs"
rm -rf "$logs/status" "$logs/trx"
rm -f "$logs"/*.log "$logs"/*.txt
mkdir -p "$logs/status"

# One build of every project the groups run (one after another: they share their dependencies).
declare -A projects=()
for g in "${selected[@]}"; do projects[$(field "$g" project)]=1; done
start_all=$SECONDS
build_failed=0
for p in "${!projects[@]}"; do
    echo "== build $(basename "$p") ($configuration)"
    if ! dotnet build "$p" -c "$configuration" -nodeReuse:false >"$logs/build_$(basename "$p").log" 2>&1; then
        build_failed=1
        echo "   FAILED: see $logs/build_$(basename "$p").log"
    fi
done
[ $build_failed -eq 0 ] || { echo "Build failed; no tests run. Logs: $logs"; exit 1; }

# The shared CPU cap, set on the slice every run's scope goes into (a runtime setting: gone at the next login).
systemctl --user set-property --runtime "$slice" CPUQuota="$cpu_cap" || { echo "Cannot cap $slice's CPU; no tests run."; exit 1; }

# A group's file name: its name with path and shell characters replaced; a long one (an int:<filter> of many terms) cut,
# with a hash of the whole to tell it apart (a name past NAME_MAX cannot be created: nothing would run).
safe() {
    local s; s=$(echo "$1" | tr ' /=~|:#()' '_________')
    [ ${#s} -gt 120 ] && s="${s:0:80}_$(printf '%s' "$1" | md5sum | cut -c1-12)"
    echo "$s"
}

# run GROUP: one test run under the lane's limits; writes the log, the leak files and a status line.
run() {
    local g=$1 lane project filter title name start rc result
    lane=$(field "$g" lane); project=$(field "$g" project); filter=$(field "$g" filter); title=$(field "$g" title)
    name=$(safe "$g")
    local mem=$unit_mem
    [ "$lane" = int ] && mem=$int_mem
    mem=${M[$g]:-$mem}
    # The limit: 30% over the group's longest recorded duration (durations are results), unless REGRESS_TIMEOUT is set.
    local limit=$run_timeout note=
    if [ -z "$limit" ]; then
        local floor=120
        [ "$lane" = int ] && floor=180
        limit=$(python3 -I "$durations" limit "$store" "$configuration" "$g@$(condition "$g")" "$floor")
        [[ "$limit" == *" beside" ]] && { limit=${limit% beside}; note=" (from its runs beside other groups)"; }
        # Until the shared cap has durations of its own, the runs' own quota's (400%, until 2026-12-16): no faster.
        [ -n "$limit" ] || { limit=$(python3 -I "$durations" limit "$store" "$configuration" "$g@400%" "$floor"); [ -z "$limit" ] || note=" (from the 400% runs)"; }
        if [ -n "$limit" ]; then limit="${limit}s"; else limit=20m; note=" (no recorded duration)"; fi
    fi
    start=$SECONDS
    echo "== start $title (limit $limit$note)"
    env ${E[$g]:-} POLARS_NET_LEAK_REPORT="$logs/leaks_$name.txt" POLARS_NET_LEAK_CHECKED="$logs/checked_$name.txt" \
        systemd-run --user --scope -q --slice="$slice" -p MemoryMax="$mem" \
        timeout "$limit" dotnet test "$project" -c "$configuration" --no-build --blame-hang-timeout 5m \
        --logger "trx;LogFileName=$name.trx" --results-directory "$logs/trx/$name" \
        ${filter:+--filter "$filter"} >"$logs/$name.log" 2>&1
    rc=$?
    result=$(grep -E "^(Passed|Failed)!" "$logs/$name.log" | tail -1 | sed -E 's/ - [^ ]+\.dll.*//; s/^ +//')
    [ $rc -eq 124 ] && result="TIMEOUT after $limit (look into it: far beyond its usual time)"
    [ -z "$result" ] && result="exit $rc"
    # Not aot: its test process only starts another program, and holds no native buffer of ours.
    [ "$g" = aot ] || grep -qx "$(basename "$project")" "$logs/checked_$name.txt" 2>/dev/null || result="$result; NATIVE LEAK CHECK DID NOT RUN"
    # Tab-separated: a filter (in the title and the group) may hold '|'.
    printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$title" $((SECONDS - start)) "$rc" "$result" "$project" "$g" "$limit" "$(condition "$g")" >"$logs/status/$name"
    echo "== done  $title ($((SECONDS - start)) s): $result"
}

# The groups of a batch, longest first by their recorded durations (those without one last, in the order given): the batch
# ends when its longest group does, so that one starts at once, and the others fill the other places around it.
longest_first() {
    local g d
    for g in $(batch "$1"); do
        d=$(python3 -I "$durations" limit "$store" "$configuration" "$g@$(condition "$g")" 0)
        d=${d% beside}
        [ -n "$d" ] || d=$(python3 -I "$durations" limit "$store" "$configuration" "$g@400%" 0)
        printf '%s\t%s\n' "${d:-0}" "$g"
    done | sort -t$'\t' -k1,1nr -s | cut -f2
}
# (Containers: one after another. A filter of the caller's may hold spaces.)
run_batch() {
    local g
    if [ "$1" = integration ]; then
        while IFS= read -r g; do run "$g" </dev/null; done < <(batch integration)
        return
    fi
    local places=${REGRESS_JOBS:-${J[$1]:-$jobs}}
    for g in $(longest_first "$1"); do
        while [ "$(jobs -rp | wc -l)" -ge "$places" ]; do wait -n; done
        run "$g" &
    done
    wait
}
for b in $batches; do run_batch "$b"; done

# Failed tests, each run again alone: passing now, the failure was load (FLAKY).
declare -A flaky=() failed_alone=()
status() { # status GROUP: reads the run's status line (a run killed before it wrote one: failed)
    local f="$logs/status/$(safe "$1")"
    if [ -f "$f" ]; then IFS=$'\t' read -r title secs rc result project _ limit _ <"$f"
    else title=$(field "$1" title); secs=0; rc=1; result="no result (killed?)"; project=$(field "$1" project); limit=5m; fi
}
for g in "${selected[@]}"; do
    name=$(safe "$g")
    status "$g"
    [ "$rc" -eq 0 ] && continue
    # The failed tests' full names (F# names may hold spaces), without a theory's arguments.
    mapfile -t names < <(grep -E "^\s+Failed [A-Za-z_]" "$logs/$name.log" | sed -E 's/^\s+Failed (.*) \[[^]]*\]\s*$/\1/; s/\(.*\)$//; s/ +$//' | sort -u)
    # Nothing to rerun by name (a timeout, a crash), or too many to be load: failed.
    [ ${#names[@]} -gt 0 ] && [ ${#names[@]} -le 20 ] && [ "$rc" -ne 124 ] || continue
    rerun=
    for n in "${names[@]}"; do rerun+="FullyQualifiedName=$(printf '%s' "$n" | sed -E 's/([\\()&|=!~,])/\\\1/g')|"; done
    rerun=${rerun%|}
    echo "== rerun alone: $title (${#names[@]} tests)"
    env ${E[$g]:-} systemd-run --user --scope -q --slice="$slice" -p MemoryMax=${M[$g]:-8G} timeout "$limit" \
        dotnet test "$project" -c "$configuration" --no-build --blame-hang-timeout 5m --filter "$rerun" >"$logs/rerun_$name.log" 2>&1
    rerun_rc=$?
    # FLAKY only when every failed test ran again and passed (a filter that matches nothing exits 0 too).
    line=$(grep -E "^(Passed|Failed)!" "$logs/rerun_$name.log" | tail -1)
    passed=$(echo "$line" | sed -nE 's/.*Passed: +([0-9]+).*/\1/p'); failed_n=$(echo "$line" | sed -nE 's/.*Failed: +([0-9]+).*/\1/p')
    if [ $rerun_rc -eq 0 ] && [ "${failed_n:-1}" -eq 0 ] && [ "${passed:-0}" -ge ${#names[@]} ]; then
        flaky[$g]="${names[*]}"
    else
        failed_alone[$g]=1
    fi
done

echo
echo "Regression (${args[*]}, $configuration) — $((SECONDS - start_all)) s — logs in $logs"
failed=0
for g in "${selected[@]}"; do
    status "$g"
    state=ok
    if [ -n "${flaky[$g]:-}" ]; then state="FLAKY (passed alone: ${flaky[$g]})"
    elif [ "$rc" -ne 0 ]; then state=FAILED; failed=1
    fi
    [[ "$result" == *"LEAK CHECK DID NOT RUN"* ]] && { state=FAILED; failed=1; }
    printf '%-28s %5ss  %-8s %s\n' "$title" "$secs" "${state%% *}" "$result"
    [ "${state%% *}" = FLAKY ] && echo "    $state"
done
if [ $failed -ne 0 ]; then
    echo "Failed tests:"
    for g in "${selected[@]}"; do
        [ -n "${flaky[$g]:-}" ] && continue
        grep -E "^\s+Failed [A-Za-z_]" "$logs/$(safe "$g").log" | sed -E 's/^\s+/    /' | head -20
    done
fi
echo
python3 -I "$durations" report "$store" "$configuration" "$logs/status" "$logs/trx"
cat "$logs"/leaks_*.txt 2>/dev/null >"$logs/native-leaks.txt"
[ -s "$logs/native-leaks.txt" ] && echo "Native buffers leaked: see $logs/native-leaks.txt"
exit $failed
