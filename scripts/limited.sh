#!/usr/bin/env bash
# Runs a command under the limits of AGENTS.md (time, memory, CPU) with a temporary directory of its own, removed when
# the command ends: what the dotnet CLI and its build nodes leave behind (a directory an invocation, sockets, pipes of
# nodes that are killed with the scope) goes with it, and so does what a killed test run left.
#   scripts/limited.sh [-m <memory, 8G>] [-c <CPU quota, 800%; none: the whole machine>] <time limit, e.g. 10m> <command>...
set -u
memory=8G cpu=800%
while getopts m:c: option; do
    case "$option" in m) memory=$OPTARG ;; c) cpu=$OPTARG ;; *) sed -n '2,5p' "${BASH_SOURCE[0]}"; exit 2 ;; esac
done
shift $((OPTIND - 1))
[ $# -ge 2 ] || { sed -n '2,5p' "${BASH_SOURCE[0]}"; exit 2; }
limit=$1; shift
scratch=$(mktemp -d "${TMPDIR:-/tmp}/limited.XXXXXX") || exit 1
trap 'rm -rf "${scratch:?}"' EXIT
quota=(); [ "$cpu" = none ] || quota=(-p CPUQuota="$cpu")
# (No build nodes kept for the next build: they would hold sockets in a directory that is gone.)
TMPDIR=$scratch MSBUILDDISABLENODEREUSE=1 systemd-run --user --scope -q -p MemoryMax="$memory" "${quota[@]}" timeout "$limit" "$@"
