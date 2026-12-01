"""Durations of regress.sh runs: recorded, compared with the last run, and turned into time limits.

How long a test takes is part of what it tests (AGENTS.md, "Durations are results"): a test that took 1 s and now
takes 10 is a regression to look into, and one 10 times faster may have stopped doing its work.

  regress-durations.py limit  <store> <configuration> <group> <floor-seconds>
      prints the group's time limit in seconds (3 times its last duration, at least the floor), or nothing when no
      duration is recorded
  regress-durations.py report <store> <configuration> <status-dir> <trx-dir>
      compares the run's groups and tests with the last recorded durations, prints what moved, then records the run

The store holds one JSON file per configuration: {"groups": {group: seconds}, "tests": {test: seconds}}. A test's
duration is recorded when it passed; a group's when its run passed.
"""
import json
import os
import sys
import xml.etree.ElementTree as ET

LIMIT_FACTOR = 3.0
TEST_RATIO = 3.0        # a test moved when it is this many times slower or faster ...
TEST_MIN_SECONDS = 0.5  # ... and took at least this long in one of the two runs
GROUP_RATIO = 1.5       # a group moved when it is this many times slower or faster ...
GROUP_MIN_SECONDS = 30  # ... by at least this many seconds
SHOWN = 20


def load(store, configuration):
    path = os.path.join(store, f"durations-{configuration}.json")
    try:
        with open(path) as f:
            return path, json.load(f)
    except (OSError, ValueError):
        return path, {"groups": {}, "tests": {}}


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


def limit(store, configuration, group, floor):
    _, data = load(store, configuration)
    last = data["groups"].get(group)
    if last is not None:
        print(int(max(floor, LIMIT_FACTOR * last)))


def ratio_text(old, new):
    return f"{new / old:.1f}x slower" if new > old else f"{old / new:.1f}x faster"


def report(store, configuration, status_dir, trx_dir):
    path, data = load(store, configuration)
    groups = {}
    for group in sorted(os.listdir(status_dir)):
        with open(os.path.join(status_dir, group)) as f:
            fields = f.readline().rstrip("\n").split("|")
        # title|seconds|rc|result|project|group|limit
        if len(fields) >= 6 and fields[2] == "0":
            groups[fields[5]] = int(fields[1])
    tests = trx_tests(trx_dir)

    moved_groups = []
    for group, new in groups.items():
        old = data["groups"].get(group)
        if old and max(old, new) / max(min(old, new), 1) >= GROUP_RATIO and abs(new - old) >= GROUP_MIN_SECONDS:
            moved_groups.append(f"    {group}: {old} s -> {new} s ({ratio_text(old, new)})")
    moved_tests = []
    for test, new in tests.items():
        old = data["tests"].get(test)
        if old is None or max(old, new) < TEST_MIN_SECONDS:
            continue
        low = max(min(old, new), 0.001)
        if max(old, new) / low >= TEST_RATIO:
            moved_tests.append((max(old, new) / low, f"    {test}: {old:.2f} s -> {new:.2f} s ({ratio_text(old, new)})"))
    moved_tests.sort(reverse=True)

    known = sum(1 for t in tests if t in data["tests"])
    print(f"Durations ({configuration}): {len(tests)} passed tests, {known} with a recorded duration.")
    if moved_groups:
        print("Groups whose time moved (look into it):")
        print("\n".join(moved_groups))
    if moved_tests:
        print(f"Tests whose time moved {TEST_RATIO:g}x or more (look into it; {len(moved_tests)} in all):")
        print("\n".join(text for _, text in moved_tests[:SHOWN]))
    if not moved_groups and not moved_tests and known:
        print("No duration moved beyond the thresholds.")

    data["groups"].update(groups)
    data["tests"].update(tests)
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
