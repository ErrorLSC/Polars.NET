#!/usr/bin/env bash
# The engine's random plans against the row model, 20000 rounds as 8 shards side by side (a few minutes; one after another they take
# twenty). Builds tests/Inazuma.Tests first. Each shard under limits of its own: one that hangs is killed and said so.
#   rounds.sh [rounds, a multiple of 8: 20000]
set -u
repo=$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)
total=${1:-20000}; each=$((total / 8)); logs=$(mktemp -d)
systemd-run --user --scope -q -p MemoryMax=10G -p CPUQuota=1200% timeout 10m dotnet build "$repo/tests/Inazuma.Tests/Inazuma.Tests.csproj" -c Debug -v q -nologo > "$logs/build.txt" 2>&1 || { tail -20 "$logs/build.txt"; exit 1; }
for i in 0 1 2 3 4 5 6 7; do
    INAZUMA_ROUNDS=$((i * each))-$(((i + 1) * each)) systemd-run --user --scope -q -p MemoryMax=4G -p CPUQuota=180% timeout 12m dotnet test "$repo/tests/Inazuma.Tests/Inazuma.Tests.csproj" \
        -c Debug --no-build --filter "FullyQualifiedName~RandomPlans_GiveWhatTheModelGives" --blame-hang-timeout 10m --results-directory "$logs/results-$i" > "$logs/shard-$i.txt" 2>&1 &
done
wait
failed=0
for i in 0 1 2 3 4 5 6 7; do
    line=$(grep -E "Passed!|Failed!" "$logs/shard-$i.txt" | tail -1)
    echo "rounds $((i * each))-$(((i + 1) * each)): ${line:-NO RESULT (killed by a limit?)}"
    case "$line" in *"Passed!"*) ;; *) failed=1; grep -E "Error Message|plans went wrong" -A12 "$logs/shard-$i.txt" | head -40 ;; esac
done
[ $failed = 0 ] && rm -rf "$logs" || echo "logs in $logs"
exit $failed
