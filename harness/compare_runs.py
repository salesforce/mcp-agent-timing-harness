#!/usr/bin/env python3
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
"""
compare_runs.py — regression/improvement comparer over 2+ runs or batches.

Usage:
  compare_runs.py <baseline> <candidate> [<candidate2> ...]
  compare_runs.py --soft <baseline> <candidate>
  compare_runs.py --metric p50 <baseline> <candidate>
  compare_runs.py --vary skill_sha <S0 run> <S1 run>      # declared experimental factor
  compare_runs.py --allow-env-mismatch <baseline> <candidate>

ENVIRONMENT GUARD: two runs are only comparable if they ran in the same
environment. Each side's run_manifest.json (or, for legacy runs without one, a manifest
derived from the stream.jsonl system:init event) is compared on ENV_KEYS: model id, client
version, tool count, MCP server set, skill hash, tool-description hash, config-script hash. On any
mismatch the pair is REFUSED (verdict REFUSED_ENV, exit 1) instead of printing
a latency delta that actually measures a client/model/server change. Keys known on only one
side are not compared (listed as unverified). Overrides: --vary KEY[,KEY] names the factor
you deliberately vary (e.g. skill_sha for S0 vs S1); --allow-env-mismatch proceeds anyway but
stamps ENV MISMATCH warnings and records them in comparison.json. A pair where NEITHER side
has any manifest/init data only warns, unless --require-manifest.

Each positional arg is a run dir (contains analysis.json) or a batch dir
(contains batch.json) — auto-detected. The FIRST arg is the baseline; every
other arg is compared against it independently. A batch collapses to a
per-tool p50/p95 aggregate over TASK-passing iterations (median-of-runs),
reusing analyze_run.aggregate_batch, so a single run and a batch compare on equal
footing.

For each tool present in both baseline and candidate, computes delta and
delta-pct on p50 and p95 (or just one, via --metric). Classifies:
  REGRESSION    — candidate worse by more than THRESHOLD_PCT AND by at least
                  MIN_DELTA_MS absolute (the floor exists so a tiny fast tool,
                  e.g. 5ms -> 6ms, doesn't flip on noise even though that's +20%)
  IMPROVEMENT   — candidate better by the same thresholds
  UNCHANGED     — everything else
  UNCOMPARABLE  — either side's task_complete is false, or (for a batch) the
                  two sides did different amounts of work (e.g. baseline made
                  4 goal calls, candidate made 2) — a "faster" run that did less
                  work isn't an improvement, so every row is forced to this
                  verdict instead of a real REGRESSION/IMPROVEMENT/UNCHANGED.

Writes comparison.json (baseline vs each candidate) into $COMPARE_OUTPUT_DIR (default ./comparison-output) and prints a
ranked human table (worst first) to stdout. Exits non-zero if ANY candidate
regressed OR was UNCOMPARABLE, unless --soft (report-only, always exit 0).
"""
import glob
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import manifest as manifest_mod  # noqa: E402

ENV_KEYS = ("model_id", "claude_code_version", "tool_count", "mcp_servers", "skill_sha",
            "tool_description_hash", "config_script_sha")


THRESHOLD_PCT = float(os.environ.get("THRESHOLD_PCT", "10"))
MIN_DELTA_MS = float(os.environ.get("MIN_DELTA_MS", "200"))


def load_side(path):
    """Load a run dir or batch dir into a common shape:
    {"kind": "run"|"batch", "label": str, "task_complete": bool,
     "goal_count": int|None, "tools": {tool: {"p50_ms":.., "p95_ms":.., "calls":..}}}."""
    path = path.rstrip("/")
    batch_json = os.path.join(path, "batch.json")
    analysis_json = os.path.join(path, "analysis.json")

    if os.path.exists(batch_json):
        with open(batch_json) as f:
            batch = json.load(f)
        agg = batch.get("aggregate", {})
        return {
            "path": path,
            "kind": "batch",
            "label": batch.get("batch_id", os.path.basename(path)),
            "task_complete": agg.get("n_task_pass", 0) > 0,
            "n_task_pass": agg.get("n_task_pass"),
            "n_total": agg.get("n_total"),
            "goal_count": None,
            "tools": agg.get("tools", {}),
        }
    elif os.path.exists(analysis_json):
        with open(analysis_json) as f:
            a = json.load(f)
        tools = {
            row["tool_name"]: {"p50_ms": row["p50_ms"], "p95_ms": row["p95_ms"], "calls": row["calls"]}
            for row in a.get("tool_latency_ranked", [])
        }
        return {
            "path": path,
            "kind": "run",
            "label": a.get("case") or os.path.basename(path),
            "task_complete": a.get("task_complete", False),
            "n_task_pass": None,
            "n_total": None,
            "goal_count": (a.get("task_signals") or {}).get("goal_count"),
            "tools": tools,
        }
    else:
        print(f"ERROR: {path} is neither a run dir (analysis.json) nor a batch dir (batch.json). "
              f"Point at a single run directory or a batch directory.", file=sys.stderr)
        sys.exit(2)


def load_manifest(path):
    """Environment manifest for a run dir or batch dir, or None if nothing is known.
    Prefers run_manifest.json; falls back to one derived from stream.jsonl's system:init
    (marked "derived": True; skill/wrapper/tool-description hashes are then None = unknown).
    A batch yields the keys that agree across its iterations; disagreeing keys become
    "<varies within batch>" so the comparison flags them."""
    path = path.rstrip("/")
    dirs = [path]
    if os.path.exists(os.path.join(path, "batch.json")):
        dirs = [os.path.dirname(f) for f in sorted(glob.glob(os.path.join(path, "*", "stream.jsonl")))
                + sorted(glob.glob(os.path.join(path, "*", "run_manifest.json")))]
        dirs = sorted(set(dirs))
    ms = []
    for d in dirs:
        mf = os.path.join(d, "run_manifest.json")
        try:
            with open(mf) as f:
                ms.append(json.load(f))
                continue
        except (OSError, ValueError):
            pass
        if os.path.exists(os.path.join(d, "stream.jsonl")):
            m = manifest_mod.build(d)
            if m.get("init_found"):
                m["derived"] = True
                m["config_script_sha"] = None  # a hash taken today means nothing for an old run
                ms.append(m)
    if not ms:
        return None
    out = {}
    for k in ENV_KEYS:
        vals = {json.dumps(m.get(k), sort_keys=True) for m in ms if m.get(k) is not None}
        out[k] = json.loads(vals.pop()) if len(vals) == 1 else ("<varies within batch>" if vals else None)
    out["derived"] = all(m.get("derived") for m in ms)
    return out


def _short(k, v):
    if isinstance(v, list):
        return f"{len(v)} servers" if k == "mcp_servers" else f"{len(v)} items"
    return repr(v)


def _diff_detail(k, b, c):
    if isinstance(b, list) and isinstance(c, list):
        only_b, only_c = sorted(set(b) - set(c)), sorted(set(c) - set(b))
        more = '...' if len(only_b) > 3 else ''
        return f"{len(b)} vs {len(c)}; only baseline: {only_b[:3]}{more}; only candidate: {only_c[:3]}"
    return f"{_short(k, b)}  !=  {_short(k, c)}"


def env_mismatches(base, cand, vary=(), require_manifest=False):
    """Return (mismatches, unverified, notes). mismatches: [(key, base, cand)] that block
    comparison. unverified: keys unknown on at least one side (not compared)."""
    mb, mc = load_manifest(base["path"]), load_manifest(cand["path"])
    if mb is None and mc is None:
        notes = ["no manifest or system:init data on either side: environment UNVERIFIED"]
        return ([("manifest", "missing", "missing")] if require_manifest else []), list(ENV_KEYS), notes
    if mb is None or mc is None:
        return [("manifest", "present" if mb else "missing", "present" if mc else "missing")], [], []
    bad, unverified = [], []
    for k in ENV_KEYS:
        vb, vc = mb.get(k), mc.get(k)
        if vb is None or vc is None:
            unverified.append(k)
        elif vb != vc and k not in vary:
            bad.append((k, vb, vc))
    return bad, unverified, []


def classify(delta_pct, delta_ms, metric_better_is_lower=True):
    """Classify a delta as REGRESSION, IMPROVEMENT or UNCHANGED using the percent and absolute floors."""
    if abs(delta_ms) < MIN_DELTA_MS:
        return "UNCHANGED"
    if abs(delta_pct) < THRESHOLD_PCT:
        return "UNCHANGED"
    worse = delta_ms > 0  # candidate slower than baseline
    return "REGRESSION" if worse else "IMPROVEMENT"


def compare_pair(baseline, candidate, metrics):
    """Return (rows, comparability_warnings, overall_verdict) for one
    baseline-vs-candidate pair. rows are per-tool dicts ready to print/serialize.
    If either side is incomplete or did different work, the pair is
    UNCOMPARABLE — rows carry no verdict rather than a misleading
    REGRESSION/IMPROVEMENT, matching the comparability guard docstring above."""
    warnings = []
    comparable = True
    if not baseline["task_complete"]:
        warnings.append(f"baseline '{baseline['label']}' has no TASK-passing data — timings are not trustworthy.")
        comparable = False
    if not candidate["task_complete"]:
        warnings.append(f"candidate '{candidate['label']}' has no TASK-passing data — timings are not trustworthy.")
        comparable = False
    if baseline.get("goal_count") is not None and candidate.get("goal_count") is not None:
        if baseline["goal_count"] != candidate["goal_count"]:
            warnings.append(
                f"baseline made {baseline['goal_count']} goal calls, candidate made {candidate['goal_count']} — "
                f"'faster' doing less work is not an improvement. Timing comparison is unreliable."
            )
            comparable = False

    base_tools = set(baseline["tools"])
    cand_tools = set(candidate["tools"])
    common = sorted(base_tools & cand_tools)
    only_base = sorted(base_tools - cand_tools)
    only_cand = sorted(cand_tools - base_tools)
    if only_base:
        names = ', '.join(t.split('__')[-1] for t in only_base)
        warnings.append(f"tools only in baseline (no candidate data): {names}")
    if only_cand:
        names = ', '.join(t.split('__')[-1] for t in only_cand)
        warnings.append(f"tools only in candidate (no baseline data): {names}")

    rows = []
    worst_verdict = "UNCHANGED"
    verdict_rank = {"UNCHANGED": 0, "IMPROVEMENT": 1, "REGRESSION": 2}
    for tool in common:
        b = baseline["tools"][tool]
        c = candidate["tools"][tool]
        row = {"tool": tool}
        tool_verdict = "UNCOMPARABLE" if not comparable else "UNCHANGED"
        for metric in metrics:
            key = f"{metric}_ms"
            bv, cv = b.get(key), c.get(key)
            if bv is None or cv is None:
                continue
            delta_ms = cv - bv
            delta_pct = (delta_ms / bv * 100.0) if bv else (100.0 if cv else 0.0)
            v = "UNCOMPARABLE" if not comparable else classify(delta_pct, delta_ms)
            row[metric] = {"baseline_ms": bv, "candidate_ms": cv, "delta_ms": round(delta_ms, 1),
                           "delta_pct": round(delta_pct, 1), "verdict": v}
            if comparable and verdict_rank[v] > verdict_rank[tool_verdict]:
                tool_verdict = v
        row["verdict"] = tool_verdict
        rows.append(row)
        if comparable and verdict_rank[tool_verdict] > verdict_rank[worst_verdict]:
            worst_verdict = tool_verdict

    if not comparable:
        worst_verdict = "UNCOMPARABLE"

    # Sort worst (regressions) first, by largest absolute delta on the first metric.
    primary = metrics[0]
    rank = {"REGRESSION": 2, "IMPROVEMENT": 1, "UNCHANGED": 0, "UNCOMPARABLE": 0}

    def sort_key(r):
        m = r.get(primary, {})
        return (-rank[r["verdict"]], -abs(m.get("delta_ms", 0)))

    rows.sort(key=sort_key)
    return rows, warnings, worst_verdict


def print_human(baseline, candidate, rows, warnings, verdict, metrics):
    """Print the ranked comparison table for one baseline/candidate pair."""
    is_tty = sys.stdout.isatty()

    def colorize(text, code):
        return f"\033[{code}m{text}\033[0m" if is_tty else text

    print(f"\n=== compare: baseline='{baseline['label']}' vs candidate='{candidate['label']}' ===")
    for w in warnings:
        print(colorize(f"  ⚠ {w}", "33"))

    if rows:
        header = f"  {'tool':32}"
        for m in metrics:
            header += f" {m+'_base':>10} {m+'_cand':>10} {'delta':>9} {'delta%':>8}"
        header += f" {'verdict':>11}"
        print(header)
        for r in rows:
            line = f"  {r['tool'].split('__')[-1]:32}"
            for m in metrics:
                mm = r.get(m, {})
                line += (f" {mm.get('baseline_ms', '-'):>10} {mm.get('candidate_ms', '-'):>10}"
                         f" {mm.get('delta_ms', '-'):>9} {mm.get('delta_pct', '-'):>7}%")
            code = {"REGRESSION": "31", "IMPROVEMENT": "32", "UNCHANGED": "0", "UNCOMPARABLE": "33"}[r["verdict"]]
            line += f" {colorize(r['verdict'], code):>20}"
            print(line)
    else:
        print("  (no tools in common between baseline and candidate)")

    code = {"REGRESSION": "31", "IMPROVEMENT": "32", "UNCHANGED": "0", "UNCOMPARABLE": "33"}[verdict]
    print(f"\nOVERALL: {colorize(verdict, code)}  (threshold={THRESHOLD_PCT}% floor={MIN_DELTA_MS}ms)")


def main():
    """Command-line entry point. Exit 1 on regression, uncomparable or refused pairs unless --soft."""
    args = sys.argv[1:]
    soft = False
    allow_env = False
    require_manifest = False
    vary = set()
    metrics = ["p50", "p95"]
    positional = []
    i = 0
    while i < len(args):
        if args[i] == "--soft":
            soft = True
        elif args[i] == "--allow-env-mismatch":
            allow_env = True
        elif args[i] == "--require-manifest":
            require_manifest = True
        elif args[i] == "--vary":
            i += 1
            vary |= {k for k in args[i].split(",") if k}
            unknown = vary - set(ENV_KEYS)
            if unknown:
                print(f"ERROR: --vary: unknown key(s) {sorted(unknown)}; valid: {list(ENV_KEYS)}", file=sys.stderr)
                sys.exit(2)
        elif args[i] == "--metric":
            i += 1
            metrics = [args[i]]
        else:
            positional.append(args[i])
        i += 1

    if len(positional) < 2:
        print("usage: compare_runs.py [--soft] [--metric p50|p95] <baseline> <candidate> [<candidate2> ...]",
              file=sys.stderr)
        sys.exit(2)

    baseline_path = positional[0]
    candidate_paths = positional[1:]

    baseline = load_side(baseline_path)

    results_dir = os.environ.get("COMPARE_OUTPUT_DIR") or os.path.join(os.getcwd(), "comparison-output")
    os.makedirs(results_dir, exist_ok=True)

    overall_regression = False
    comparisons = []
    for cand_path in candidate_paths:
        candidate = load_side(cand_path)
        bad, unverified, notes = env_mismatches(baseline, candidate, vary, require_manifest)
        env = {"mismatches": [{"key": k, "baseline": b, "candidate": c} for k, b, c in bad],
               "unverified": unverified, "varied_on_purpose": sorted(vary), "override": allow_env}
        if bad and not allow_env:
            print(f"\n!! REFUSED: {baseline['label']} vs {candidate['label']} ran in different environments:",
                  file=sys.stderr)
            for k, b, c in bad:
                print(f"   - {k}: {_diff_detail(k, b, c)}", file=sys.stderr)
            print("   A latency delta across these would measure the environment, not the change. "
                  "Use --vary KEY for a deliberate factor or --allow-env-mismatch to override.", file=sys.stderr)
            comparisons.append({"baseline": baseline["label"], "candidate": candidate["label"],
                                "warnings": [], "rows": [], "verdict": "REFUSED_ENV", "environment": env})
            overall_regression = True
            continue
        rows, warnings, verdict = compare_pair(baseline, candidate, metrics)
        warnings = list(warnings) + notes
        if bad:
            warnings += [f"ENV MISMATCH (override): {k}: {_diff_detail(k, b, c)}" for k, b, c in bad]
        if unverified and set(unverified) != set(ENV_KEYS):
            warnings.append("environment keys not verifiable on both sides: " + ", ".join(unverified))
        print_human(baseline, candidate, rows, warnings, verdict, metrics)
        comparisons.append({
            "baseline": baseline["label"],
            "candidate": candidate["label"],
            "warnings": warnings,
            "rows": rows,
            "verdict": verdict,
            "environment": env,
        })
        if verdict in ("REGRESSION", "UNCOMPARABLE"):
            overall_regression = True

    out_path = os.path.join(results_dir, "comparison.json")
    with open(out_path, "w") as f:
        json.dump({
            "threshold_pct": THRESHOLD_PCT,
            "min_delta_ms": MIN_DELTA_MS,
            "metrics": metrics,
            "comparisons": comparisons,
        }, f, indent=2)
    print(f"\ncomparison.json: {out_path}")

    if soft:
        sys.exit(0)
    sys.exit(1 if overall_regression else 0)


if __name__ == "__main__":
    main()
