"""Durations of regress.sh runs: recorded, compared with the last run, and turned into time limits.

How long a test takes is part of what it tests (AGENTS.md, "Durations are results"): a test that took 1 s and now
takes 10 is a regression to look into, and one 10 times faster may have stopped doing its work.

  regress-durations.py limit  <store> <configuration> <group@condition> <floor-seconds>
      prints the group's time limit in seconds (1.3 times its longest recorded duration under the condition, at least the
      floor); without one under the condition, that of its longest under the same CPU cap beside any groups, followed by
      " beside", or nothing when no duration is recorded
  regress-durations.py report <store> <configuration> <status-dir> <trx-dir>
      compares the run's groups and tests with the last recorded durations, prints what moved, then records the run

The store holds one JSON file per configuration: {"groups": {group@condition: [seconds...]}, "tests":
{group@condition|test: [seconds...]}}, the last HISTORY durations of each, newest last: a group, and a test, keyed by the
group it ran in and its condition, the CPU cap it ran under and the groups run beside it (`shared1400% with
conformance,fsharp`, `shared1400% with nothing else`): a test runs slower among Spark sessions than alone, every test
slower under half the CPU, and LINQ beside TPC-DS 100 s where alone 70 s. A run is compared only with runs under the
same condition; keys of the CPU cap alone (`group@shared1400%`, before 2026-12-17) give limits, never comparisons. A test's duration is recorded when it passed; a group's when its run
passed. A run is compared with the range of the recorded ones: tests run side by side (projects in parallel, and xunit
runs a project's classes in parallel), so a single test's wall time jitters by seconds; a move counts only when it
leaves the range by a factor AND by enough seconds.
"""
import json
import os
import sys
import xml.etree.ElementTree as ET

HISTORY = 5
LIMIT_FACTOR = 1.3      # a group's limit: this many times its longest recorded duration (AGENTS.md: at most 30% over)
TEST_RATIO = 3.0        # a test moved when it is this many times slower (faster) than its slowest (fastest) record ...
TEST_MIN_SECONDS = 5.0  # ... and that many seconds away from it (1 s -> 10 s is a move; scheduling jitter is not)
GROUP_RATIO = 1.15      # a group moved likewise (reported well before it reaches its limit) ...
GROUP_MIN_SECONDS = 30  # ... by at least this many seconds
SHOWN = 20


def load(store, configuration):
    path = os.path.join(store, f"durations-{configuration}.json")
    try:
        with open(path) as f:
            data = json.load(f)
    except (OSError, ValueError):
        return path, {"groups": {}, "tests": {}}
    for kind in ("groups", "tests"):  # single values (the first format) as histories of one
        data[kind] = {k: v if isinstance(v, list) else [v] for k, v in data.get(kind, {}).items()}
    return path, data


def moved(history, new, ratio, min_seconds):
    """How a duration left its recorded range ("N.Nx slower/faster"), or None when it stayed in it."""
    low, high = min(history), max(history)
    if new >= ratio * high and new - high >= min_seconds:
        return f"{new / max(high, 0.001):.1f}x slower than its slowest"
    if new * ratio <= low and low - new >= min_seconds:
        return f"{low / max(new, 0.001):.1f}x faster than its fastest"
    return None


def remember(store, key, value):
    store[key] = (store.get(key, []) + [value])[-HISTORY:]


def seconds(duration):
    """A trx duration (hh:mm:ss.fffffff) in seconds."""
    h, m, s = duration.split(":")
    return int(h) * 3600 + int(m) * 60 + float(s)


def trx_tests(trx_dir):
    """Every passed test of the run's trx files: {name: seconds}."""
    tests = {}
    for root, _, files in os.walk(trx_dir):
        for name in files:
            if not name.endswith(".trx"):
                continue
            try:
                tree = ET.parse(os.path.join(root, name))
            except ET.ParseError:
                continue
            for result in tree.iter():
                if not result.tag.endswith("UnitTestResult") or result.get("outcome") != "Passed":
                    continue
                if result.get("duration") and result.get("testName"):
                    tests[result.get("testName")] = seconds(result.get("duration"))
    return tests


def limit(store, configuration, key, floor):
    _, data = load(store, configuration)
    history = data["groups"].get(key)
    if history:
        print(int(max(floor, LIMIT_FACTOR * max(history))))
        return
    # Not yet run beside these groups: its longest under the same CPU cap, beside any (or recorded by the cap alone).
    cap = key.split(" with ", 1)[0]
    others = [d for k, h in data["groups"].items() if k == cap or k.startswith(cap + " with ") for d in h]
    if others:
        print(int(max(floor, LIMIT_FACTOR * max(others))), "beside")


def report(store, configuration, status_dir, trx_dir):
    path, data = load(store, configuration)
    groups, tests = {}, {}
    for name in sorted(os.listdir(status_dir)):
        with open(os.path.join(status_dir, name)) as f:
            fields = f.readline().rstrip("\n").split("\t")
        # title, seconds, rc, result, project, group, limit, cpu: tab-separated (a filter may hold '|')
        if len(fields) < 8:
            continue
        key = f"{fields[5]}@{fields[7]}"
        # A run stopped before its summary (killed: no "Passed!") is no duration; its passed tests' are.
        if fields[2] == "0" and fields[3].startswith("Passed!"):
            groups[key] = int(fields[1])
        for test, value in trx_tests(os.path.join(trx_dir, name)).items():
            tests[f"{key}|{test}"] = value

    moved_groups = []
    for group, new in groups.items():
        history = data["groups"].get(group)
        if history and (how := moved(history, new, GROUP_RATIO, GROUP_MIN_SECONDS)):
            moved_groups.append(f"    {group}: {new} s, recorded {min(history)}–{max(history)} s ({how})")
    moved_tests = []
    for test, new in tests.items():
        history = data["tests"].get(test)
        if history and (how := moved(history, new, TEST_RATIO, TEST_MIN_SECONDS)):
            moved_tests.append((abs(new - max(history)), f"    {test}: {new:.2f} s, recorded {min(history):.2f}–{max(history):.2f} s ({how})"))
    moved_tests.sort(reverse=True)

    known = sum(1 for t in tests if t in data["tests"])
    print(f"Durations ({configuration}): {len(tests)} passed tests, {known} with a recorded duration under the same condition.")
    first = sorted(g for g in groups if g not in data["groups"])
    if first:
        print("First run under its condition (recorded, not compared):")
        print("\n".join(f"    {g}" for g in first))
    if moved_groups:
        print("Groups whose time moved (look into it):")
        print("\n".join(moved_groups))
    if moved_tests:
        print(f"Tests that left their recorded range {TEST_RATIO:g}x and by {TEST_MIN_SECONDS:g} s or more (look into it; {len(moved_tests)} in all):")
        print("\n".join(text for _, text in moved_tests[:SHOWN]))
    if not moved_groups and not moved_tests and known:
        print("No duration moved beyond the thresholds.")

    for group, value in groups.items():
        remember(data["groups"], group, value)
    for test, value in tests.items():
        remember(data["tests"], test, value)
    os.makedirs(store, exist_ok=True)
    with open(path + ".tmp", "w") as f:
        json.dump(data, f, sort_keys=True)
    os.replace(path + ".tmp", path)


if __name__ == "__main__":
    command, store, configuration = sys.argv[1:4]
    if command == "limit":
        limit(store, configuration, sys.argv[4], int(sys.argv[5]))
    elif command == "report":
        report(store, configuration, sys.argv[4], sys.argv[5])
    else:
        sys.exit(f"unknown command: {command}")
