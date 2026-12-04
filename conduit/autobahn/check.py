#!/usr/bin/env python3
"""Compare an Autobahn report index.json to switch-ws's expected results.

Exit 0: every case matches (an expected case listing alternatives matches any of them).
Exit 1: mismatch. Exit 2: malformed input.
"""
import argparse
import collections
import copy
import json
import os
import subprocess
import sys
import tempfile

AGENT = "switch-ws"
COMPARED = ("behavior", "behaviorClose", "remoteCloseCode")
DEFAULT_EXPECTED = os.path.join(os.path.dirname(os.path.abspath(__file__)), "expected-results-switch-ws.json")


class Malformed(Exception):
    pass


class AgentMismatch(Exception):
    pass


def reject_duplicates(path):
    def hook(pairs):
        obj = {}
        for key, value in pairs:
            if key in obj:
                raise Malformed("%s: duplicate key %r" % (path, key))
            obj[key] = value
        return obj
    return hook


def check_case(path, case_id, case):
    if not isinstance(case, dict):
        raise Malformed("%s: case %s is not an object" % (path, case_id))
    for field in COMPARED:
        if field not in case:
            raise Malformed("%s: case %s missing field %r" % (path, case_id, field))
    for field in ("behavior", "behaviorClose"):
        if not isinstance(case[field], str):
            raise Malformed("%s: case %s field %r is %r, not a string" % (path, case_id, field, case[field]))
    code = case["remoteCloseCode"]
    if code is not None and (type(code) is not int):
        raise Malformed("%s: case %s remoteCloseCode is %r, not an int or null" % (path, case_id, code))
    if "reportfile" in case and not isinstance(case["reportfile"], str):
        raise Malformed("%s: case %s reportfile is %r, not a string" % (path, case_id, case["reportfile"]))


def load_cases(path, alternatives=False):
    """Case id -> case. With `alternatives` (the expected file), case id -> list of the
    accepted cases: a case given as a non-empty list accepts any of them."""
    try:
        with open(path) as f:
            data = json.load(f, object_pairs_hook=reject_duplicates(path))
    except (OSError, ValueError) as e:
        raise Malformed("%s: unreadable JSON: %s" % (path, e))
    if not isinstance(data, dict):
        raise Malformed("%s: top level is %s, not an object" % (path, type(data).__name__))
    if list(data) != [AGENT]:
        raise AgentMismatch("%s: expected exactly one agent key %r, got %r" % (path, AGENT, list(data)))
    cases = data[AGENT]
    if not isinstance(cases, dict):
        raise Malformed("%s: agent %r value is not an object" % (path, AGENT))
    for case_id, case in cases.items():
        if alternatives:
            if not isinstance(case, list):
                case = cases[case_id] = [case]
            if not case:
                raise Malformed("%s: case %s lists no alternatives" % (path, case_id))
            for alternative in case:
                check_case(path, case_id, alternative)
        else:
            check_case(path, case_id, case)
    return cases


def case_sort_key(case_id):
    return [(0, int(p), "") if p.isdigit() else (1, 0, p) for p in case_id.split(".")]


def triple(case):
    return tuple(case[f] for f in COMPARED)


def compare(report_path, expected_path):
    report = load_cases(report_path)
    expected = load_cases(expected_path, alternatives=True)
    counts = collections.Counter((c["behavior"], c["behaviorClose"]) for c in report.values())
    print("report %s: %d cases" % (report_path, len(report)))
    for (behavior, behavior_close), n in sorted(counts.items()):
        print("  %-14s %-14s %d" % (behavior, behavior_close, n))

    report_dir = os.path.dirname(os.path.abspath(report_path))
    missing = sorted(set(expected) - set(report), key=case_sort_key)
    extra = sorted(set(report) - set(expected), key=case_sort_key)
    diverging = []
    for case_id in sorted(set(expected) & set(report), key=case_sort_key):
        if triple(report[case_id]) not in [triple(c) for c in expected[case_id]]:
            diverging.append(case_id)

    for case_id in diverging:
        reportfile = report[case_id].get("reportfile")
        location = os.path.join(report_dir, reportfile) if reportfile else "(no reportfile)"
        accepted = " or ".join(repr(triple(c)) for c in expected[case_id])
        print("DIVERGES %s expected=%s actual=%r report=%s"
              % (case_id, accepted, triple(report[case_id]), location))
    for case_id in missing:
        print("MISSING %s" % case_id)
    for case_id in extra:
        print("EXTRA %s" % case_id)

    if diverging or missing or extra:
        print("FAIL: %d diverging, %d missing, %d extra (fields %s)"
              % (len(diverging), len(missing), len(extra), ", ".join(COMPARED)))
        return 1
    print("PASS: %d cases match %s" % (len(report), expected_path))
    return 0


def self_test(expected_path):
    with open(expected_path) as f:
        base = json.load(f)
    base[AGENT] = {case_id: copy.deepcopy(value[0] if isinstance(value, list) else value)
                   for case_id, value in base[AGENT].items()}
    any_case = next(iter(base[AGENT]))
    with tempfile.TemporaryDirectory() as tmp:
        ok_path = os.path.join(tmp, "ok.json")
        with open(ok_path, "w") as f:
            json.dump(base, f)
        assert compare(ok_path, expected_path) == 0
        bad = copy.deepcopy(base)
        bad[AGENT][any_case]["behavior"] = "UNEXPECTED"
        bad_path = os.path.join(tmp, "bad.json")
        with open(bad_path, "w") as f:
            json.dump(bad, f)
        assert compare(bad_path, expected_path) == 1
    print("self-test passed")
    return 0


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("index", nargs="?", help="Autobahn report index.json")
    parser.add_argument("--expected", default=DEFAULT_EXPECTED)
    parser.add_argument("--self-test", action="store_true")
    args = parser.parse_args()
    try:
        if args.self_test:
            return self_test(args.expected)
        if not args.index:
            parser.error("index.json path required")
        return compare(args.index, args.expected)
    except AgentMismatch as e:
        print("FAIL: %s" % e)
        return 1
    except Malformed as e:
        print("malformed input: %s" % e, file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
