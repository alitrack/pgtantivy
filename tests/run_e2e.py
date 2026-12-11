#!/usr/bin/env python3
"""Run the .sql e2e suites and check their numbers against tests/expected/.

Each suite prints `label` / `value` pairs (psql -A -F'|' -P footer=off), so the
check is a plain comparison — no eyeballing. Some suites deliberately provoke an
error (the buffer caps); those messages must still be the expected ones, which is
why an unexpected ERROR fails the run even though ON_ERROR_STOP is 0.

    python3 tests/run_e2e.py              # check
    python3 tests/run_e2e.py --record     # rewrite tests/expected/*.json

Requires: a built libpgtantivy.so already copied to $PGTANTIVY_LIB (the suites
LOAD it by absolute path) and a database named by $PGDATABASE (default postgres).
"""
import argparse
import json
import os
import re
import subprocess
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
SUITES = [
    "transactional_insert_e2e",
    "scan_completeness_e2e",
    "pending_cap_e2e",
    "recheck_e2e",
    "vacuum_stats_e2e",
    "multi_index_flush_e2e",
]
ERROR_RE = re.compile(r"错误|^ERROR:|^psql:.*错误|^psql:.*ERROR")
# The severity word is localized by the *server's* lc_messages, which CI and a
# dev box need not agree on; everything after it is our own message text.
SEVERITY_RE = re.compile(r"^(psql:[^:]+:\d+:\s*)(?:错误|ERROR)\s*:\s*", re.I)
LABEL_RE = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]*$")


def run_suite(name):
    sql = os.path.join(HERE, name + ".sql")
    cmd = [
        "psql", "-X", "-q", "-A", "-F|", "-P", "footer=off",
        "-v", "ON_ERROR_STOP=0", "-d", os.environ.get("PGDATABASE", "postgres"),
        "-f", sql,
    ]
    # stderr carries the ERRORs; merge it so an *unexpected* one can fail the run
    env = dict(os.environ, LC_ALL="C", LANG="C", LANGUAGE="C")
    proc = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                          text=True, timeout=900, env=env)
    lines = proc.stdout.splitlines()
    pairs, errors = {}, []
    i = 0
    while i < len(lines):
        line = lines[i].strip()
        if ERROR_RE.search(line):
            errors.append(line)
            i += 1
            continue
        if "|" not in line and LABEL_RE.match(line) and i + 1 < len(lines):
            value = lines[i + 1].strip()
            if value and "|" not in value and not ERROR_RE.search(value):
                pairs[line] = value
                i += 2
                continue
        i += 1
    # drop the absolute path and the localized severity word so the recording is
    # portable across machines and locales
    errors = [SEVERITY_RE.sub(r"\1", re.sub(r"^psql:.*?([^/]+)\.sql:", r"psql:\1:", e))
              for e in errors]
    return pairs, errors


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--record", action="store_true",
                    help="rewrite the baseline (refuses to change an existing one without --force)")
    ap.add_argument("--force", action="store_true",
                    help="with --record: overwrite a baseline whose values changed")
    args = ap.parse_args()
    exp_dir = os.path.join(HERE, "expected")
    os.makedirs(exp_dir, exist_ok=True)
    failures = 0
    for name in SUITES:
        pairs, errors = run_suite(name)
        want_path = os.path.join(exp_dir, name + ".json")
        if not pairs:
            # never record (or pass) an empty run: an unparsed suite must look
            # like a failure, not like "0 assertions, all good"
            print(f"FAIL {name}: produced no assertions (psql failed?)")
            failures += 1
            continue
        if args.record:
            new = {"pairs": pairs, "allowed_errors": errors}
            if os.path.exists(want_path) and not args.force:
                old = json.load(open(want_path))
                changed = [f"{k}: {old['pairs'].get(k)} -> {v}"
                           for k, v in pairs.items() if old["pairs"].get(k) != v]
                changed += [f"{k}: {old['pairs'][k]} -> (gone)"
                            for k in old["pairs"] if k not in pairs]
                if changed or old.get("allowed_errors") != errors:
                    # a baseline is the definition of "correct"; rewriting it from
                    # a run that disagrees with it is how a broken run becomes truth
                    print(f"REFUSED {name}: the run disagrees with the baseline")
                    for c in changed[:10]:
                        print("   -", c)
                    failures += 1
                    continue
                print(f"ok   {name}: baseline unchanged")
                continue
            with open(want_path, "w") as fh:
                json.dump(new, fh, indent=2, ensure_ascii=False, sort_keys=True)
                fh.write("\n")
            print(f"recorded {name}: {len(pairs)} pairs, {len(errors)} error lines")
            continue
        if not os.path.exists(want_path):
            print(f"FAIL {name}: no {want_path} (run with --record first)")
            failures += 1
            continue
        want = json.load(open(want_path))
        bad = []
        for k, v in want["pairs"].items():
            if k not in pairs:
                bad.append(f"missing {k}")
            elif pairs[k] != v:
                bad.append(f"{k}: expected {v}, got {pairs[k]}")
        for k in pairs:
            if k not in want["pairs"]:
                bad.append(f"unexpected new assertion {k}={pairs[k]}")
        for e in errors:
            if e not in want.get("allowed_errors", []):
                bad.append(f"unexpected error: {e}")
        # the reverse direction matters too: an error the baseline expects must
        # still happen, or the suite has quietly stopped testing that path
        for w in want.get("allowed_errors", []):
            if w not in errors:
                bad.append(f"expected error did not occur: {w}")
        if bad:
            failures += 1
            print(f"FAIL {name} ({len(bad)} problems)")
            for b in bad[:20]:
                print("   -", b)
        else:
            print(f"ok   {name} ({len(pairs)} assertions)")
    if failures:
        print(f"\n{failures} suite(s) failed")
        return 1
    print(f"\nall {len(SUITES)} suites passed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
