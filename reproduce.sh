#!/usr/bin/env bash
# Copyright (c) 2026, Salesforce, Inc.
# SPDX-License-Identifier: Apache-2
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
# Regenerate every table from the committed synthetic example traces and diff against
# expected/. No network, no LLM, python3 stdlib only. Exit 0 iff identical.
#   ./reproduce.sh            check mode
#   ./reproduce.sh --update   rewrite expected/ (then review the git diff)
set -u
HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$HERE"
PY="${PYTHON:-python3}"
UPDATE=0
[ "${1:-}" = "--update" ] && UPDATE=1

TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT
GEN="$TMP/generated-traces"
WORK="$TMP/work"
OUT="$TMP/expected"
mkdir -p "$WORK" "$OUT"
fail=0

echo "[1/4] regenerate example traces (deterministic) and compare to committed copy"
"$PY" "$HERE/make_example_traces.py" --out "$GEN" >/dev/null || { echo "generator failed"; exit 1; }
if ! diff -r "$GEN" "$HERE/example-traces" >"$TMP/trace.diff"; then
  echo "FAIL: example-traces differ from generator output"; head -20 "$TMP/trace.diff"; fail=1
fi

echo "[2/4] per-run analysis (analyze_run.py) and time decomposition"
for d in "$HERE"/example-traces/*/; do
  name="$(basename "$d")"
  cp -R "$d" "$WORK/$name"
  # analyze_run exits non-zero when a check fails (e.g. the hung-call trace has an unpaired Pre);
  # that is expected for some synthetic runs, so the exit code is ignored and the output file is checked
  # run from WORK with a relative path so analysis.json's run_dir is machine-independent
  (cd "$WORK" && "$PY" "$ROOT/harness/analyze_run.py" "$name" >/dev/null 2>&1)
  [ -f "$WORK/$name/analysis.json" ] || { echo "FAIL: analyze_run produced no analysis.json for $name"; fail=1; continue; }
  mkdir -p "$OUT/$name"
  for f in analysis.json tool_latency.csv payload_by_tool.csv; do cp "$WORK/$name/$f" "$OUT/$name/$f"; done
  "$PY" "$ROOT/harness/time_decomposition.py" "$WORK/$name" --json --turns > "$OUT/$name/time_decomposition.json" || fail=1
done
"$PY" "$ROOT/harness/time_decomposition.py" --batch "$HERE/example-traces" > "$OUT/decomposition_table.txt" || fail=1

echo "[3/4] regression simulation (seeded; SIMULATION, model time assumed)"
"$PY" "$HERE/sim/regression_sim.py" --seeds 500 > "$OUT/regression_sim.txt" || fail=1

echo "[4/4] compare to expected/"
if [ "$UPDATE" = 1 ]; then
  rm -rf "$HERE/expected" && mkdir -p "$HERE/expected" && cp -R "$OUT/." "$HERE/expected/"
  echo "expected/ rewritten"
  exit "$fail"
fi
if ! diff -r "$OUT" "$HERE/expected" >"$TMP/out.diff"; then
  echo "FAIL: regenerated tables differ from expected/"; head -40 "$TMP/out.diff"; fail=1
fi
if [ "$fail" = 0 ]; then echo "OK: all tables identical to expected"; else echo "FAILED"; fi
exit "$fail"
