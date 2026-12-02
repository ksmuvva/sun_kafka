#!/usr/bin/env bash
# Runs a set of tests many times and reports how often they fail.
#
#   scripts/repeat-suite.sh RUNS "TestA,TestB*" [OUTPUT_DIR]
#
# For each run it clears the surefire reports, runs only those tests, and records the exit code, the duration and the names
# of any tests that failed. At the end it writes OUTPUT_DIR/runs.csv and OUTPUT_DIR/report.md.
#
# Environment:
#   MVN            the maven command (default: mvn)
#   SKIP_COMPILE   set to 1 if the project is already compiled
#   TEST_*         passed through, so the same script can repeat the tests against real services
#
# "0 failures in N runs" is NOT "never fails": the report gives the exact 95% upper bound on the true failure rate, which for
# 0 failures is about 3/N (for 50 runs, about 6%).
set -u
RUNS="${1:?usage: repeat-suite.sh RUNS TESTS [OUTPUT_DIR]}"
TESTS="${2:?usage: repeat-suite.sh RUNS TESTS [OUTPUT_DIR]}"
OUT="${3:-target/flake-report}"
MVN="${MVN:-mvn}"

mkdir -p "$OUT"
CSV="$OUT/runs.csv"
echo "run,exit,seconds,tests,failures,errors,skipped,failed_tests" > "$CSV"

if [ "${SKIP_COMPILE:-0}" != "1" ]; then
  $MVN -B -q test-compile -Djacoco.skip=true > "$OUT/compile.log" 2>&1 || { echo "compile failed, see $OUT/compile.log"; exit 2; }
fi

summarise() {  # prints: tests failures errors skipped failed_tests
  python3 - <<'PY'
import glob, re
import xml.etree.ElementTree as ET
t = f = e = s = 0
failed = []
for path in glob.glob("target/surefire-reports/TEST-*.xml"):
    root = ET.parse(path).getroot()
    t += int(root.get("tests", 0)); f += int(root.get("failures", 0)); e += int(root.get("errors", 0)); s += int(root.get("skipped", 0))
    for case in root.iter("testcase"):
        if case.find("failure") is not None or case.find("error") is not None:
            failed.append(case.get("classname", "").split(".")[-1] + "." + case.get("name", ""))
print(t, f, e, s, ";".join(sorted(failed)) or "-")
PY
}

for i in $(seq 1 "$RUNS"); do
  rm -rf target/surefire-reports
  start=$(date +%s)
  $MVN -B ${MVN_OFFLINE:+-o} -q surefire:test -Djacoco.skip=true -Dtest="$TESTS" > "$OUT/run-$i.log" 2>&1
  code=$?
  seconds=$(( $(date +%s) - start ))
  read -r tests failures errors skipped failed <<< "$(summarise)"
  echo "$i,$code,$seconds,$tests,$failures,$errors,$skipped,$failed" >> "$CSV"
  if [ "$code" -eq 0 ]; then rm -f "$OUT/run-$i.log"; fi   # keep logs only for runs that failed
  echo "run $i/$RUNS: exit=$code ${seconds}s tests=$tests failures=$failures errors=$errors"
done

python3 - "$CSV" "$OUT/report.md" "$TESTS" <<'PY'
import csv, math, statistics, sys, collections
rows = list(csv.DictReader(open(sys.argv[1])))
n = len(rows)
bad = [r for r in rows if r["exit"] != "0"]
k = len(bad)

def upper_bound(k, n, alpha=0.05):
    """Exact (Clopper-Pearson) one-sided upper confidence bound for the failure rate: P(X <= k | n, p) = alpha."""
    if k >= n:
        return 1.0
    lo, hi = 0.0, 1.0
    for _ in range(100):
        p = (lo + hi) / 2
        cdf = sum(math.comb(n, j) * p**j * (1 - p) ** (n - j) for j in range(k + 1))
        if cdf > alpha:
            lo = p
        else:
            hi = p
    return hi

secs = [int(r["seconds"]) for r in rows]
tests = sorted({int(r["tests"]) for r in rows})
names = collections.Counter(t for r in bad for t in r["failed_tests"].split(";") if t and t != "-")
lines = [
    "# Repeat-run report", "",
    f"- tests run each time: `{sys.argv[3]}` ({', '.join(map(str, tests))} test cases per run)",
    f"- runs: **{n}**, passed: **{n - k}**, failed: **{k}**",
    f"- observed failure rate: **{100 * k / n:.1f}%**",
    f"- exact 95% upper bound on the true failure rate: **{100 * upper_bound(k, n):.1f}%**",
    f"- duration per run: median {statistics.median(secs)} s, longest {max(secs)} s", "",
]
if names:
    lines += ["## Tests that failed", ""] + [f"- `{name}`: failed in {c} of {n} runs" for name, c in names.most_common()] + [""]
lines += [
    "## How to read this", "",
    "A failure rate of 0 in N runs does not prove the tests never fail; the upper bound above is the most a failure rate could be",
    "and still produce this result 1 time in 20. More runs shrink the bound (roughly 3 divided by N when there are no failures).",
    "Runs are sequential on one machine, so this says nothing about failures that only appear under heavy parallel load or on",
    "other hardware.", "",
]
open(sys.argv[2], "w").write("\n".join(lines))
print("\n".join(lines))
PY
