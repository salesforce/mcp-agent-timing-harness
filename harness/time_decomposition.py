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
"""Non-overlapping wall-clock decomposition of one run.

Builds one timeline over [start_epoch, start_epoch + shell_e2e_sec] from:
  M      model request spans (per assistant message.id)
  T_mcp  MCP calls: hook Pre->Post, else Pre->stream tool_result, else
         stream tool_use->tool_result, else (hung) -> end of run
  T_loc  non-MCP tool calls: stream tool_use->tool_result
and labels every instant with exactly one bucket, so that

  E2E = model_only + concurrent + mcp_only + local_only + unattributed

holds exactly (all intervals are clipped to the run window).

Usage:
  python3 harness/time_decomposition.py <run_dir> [--json] [--write]
  python3 harness/time_decomposition.py --batch out [--json]

Only aggregated numbers are ever emitted; stream content is never printed.
"""
import argparse
import bisect
import json
import os
import re
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from analyze_run import read_jsonl, parse_iso_ts  # noqa: E402

BUCKETS = ("model_only", "concurrent", "mcp_only", "local_only", "unattributed")
SUBAGENT_TOOLS = {"Agent", "Task"}
# Unattributed time = wall clock covered by no model/MCP/local interval. Every run carries some
# fixed startup/teardown overhead (client boot, server connect, result flush), and each call has
# a small client-dispatch gap before it starts. A run is flagged low_coverage (ineligible) only
# when its unexplained time exceeds BOTH an absolute floor (UNATTRIBUTED_FLOOR_SEC) AND the share
# of E2E allowed by COVERAGE_MIN. Unexplained time = unattributed minus a per-call dispatch
# allowance: each call's gap (uncovered time immediately before its start) is forgiven up to
# DISPATCH_ALLOWANCE_SEC. These are tunable defaults, not validated values: set them from
# measurements of your own client with the environment variables below.
UNATTRIBUTED_FLOOR_SEC = float(os.environ.get("TIMING_UNATTRIBUTED_FLOOR_SEC", "30"))
COVERAGE_MIN = float(os.environ.get("TIMING_COVERAGE_MIN", "0.95"))
DISPATCH_ALLOWANCE_SEC = float(os.environ.get("TIMING_DISPATCH_ALLOWANCE_SEC", "1"))
# Tool errors the harness itself caused (client permission/sandbox/parser refusals of a
# local tool call) vs errors the server returned. Matched on the tool_result text.
HARNESS_ERR_RE = re.compile(
    r"requested permissions? to|haven't granted it yet|was blocked\. For security|"
    r"can't be checked before it runs|Parser skipped input|permission to use",
    re.I)
# A Pre with no Post still open after this many seconds is flagged hung. Set it below your
# client's tool timeout.
HUNG_SEC = float(os.environ.get("TIMING_HUNG_SEC", "100"))


# ---- interval helpers -------------------------------------------------------
def clip(iv, lo, hi):
    """Clip interval `iv` to [lo, hi]; return None if nothing remains."""
    a, b = max(iv[0], lo), min(iv[1], hi)
    return (a, b) if b > a else None


def dispatch_gaps(starts, covered, eps=1e-6):
    """Uncovered seconds immediately before each call start. `covered` = merged model/MCP/local
    intervals. A start strictly inside an interval (parallel, or contiguous with a model span)
    has gap 0, as does a start with nothing before it (that is startup, reported separately)."""
    out = []
    for a in starts:
        if any(x <= a - eps < y for x, y in covered):
            out.append(0.0)
            continue
        prev = [y for x, y in covered if y <= a + eps]
        out.append(max(0.0, a - max(prev)) if prev else 0.0)
    return out


def union(ivs):
    """Merge overlapping intervals into a sorted list of disjoint (start, end) tuples."""
    out = []
    for a, b in sorted(ivs):
        if out and a <= out[-1][1]:
            out[-1][1] = max(out[-1][1], b)
        else:
            out.append([a, b])
    return [tuple(x) for x in out]


def length(U):
    """Total length of a list of disjoint intervals."""
    return sum(b - a for a, b in U)


def intersect_len(A, B):
    """Total overlap length between two sorted lists of disjoint intervals."""
    i = j = 0
    tot = 0.0
    while i < len(A) and j < len(B):
        tot += max(0.0, min(A[i][1], B[j][1]) - max(A[i][0], B[j][0]))
        if A[i][1] < B[j][1]:
            i += 1
        else:
            j += 1
    return tot


def _inside(U, starts, t):
    k = bisect.bisect_right(starts, t) - 1
    return k >= 0 and U[k][0] <= t < U[k][1]


def sweep(lo, hi, M, Tm, Tl):
    """Label every instant of [lo,hi) with exactly one bucket. M/Tm/Tl are unions."""
    pts = {lo, hi}
    for U in (M, Tm, Tl):
        for a, b in U:
            pts.add(a)
            pts.add(b)
    pts = sorted(p for p in pts if lo <= p <= hi)
    sM, sT, sL = ([u[0] for u in U] for U in (M, Tm, Tl))
    tot = dict.fromkeys(BUCKETS, 0.0)
    for a, b in zip(pts, pts[1:]):
        mid = (a + b) / 2
        m, t, loc = _inside(M, sM, mid), _inside(Tm, sT, mid), _inside(Tl, sL, mid)
        if m:
            k = "concurrent" if (t or loc) else "model_only"
        elif t:
            k = "mcp_only"
        elif loc:
            k = "local_only"
        else:
            k = "unattributed"
        tot[k] += b - a
    return tot


# ---- loading ----------------------------------------------------------------
def _read_json(path):
    try:
        with open(path) as f:
            return json.load(f)
    except Exception:
        return None


def decompose(run_dir):
    """Return a result dict. Never raises for bad runs: sets status='skipped' + reason."""
    run_dir = run_dir.rstrip("/")
    res = {"run": os.path.basename(run_dir), "status": "ok", "skip_reason": None, "flags": {}}

    def skip(reason):
        res["status"] = "skipped"
        res["skip_reason"] = reason
        return res

    meta = _read_json(os.path.join(run_dir, "run_meta.json"))
    result = _read_json(os.path.join(run_dir, "result.json"))
    if meta is None:
        return skip("missing run_meta.json")
    if meta.get("start_epoch") is None:
        return skip("missing start_epoch")
    if result is None:
        return skip("missing result.json")
    stream = read_jsonl(os.path.join(run_dir, "stream.jsonl"))
    if not stream:
        return skip("missing/empty stream.jsonl")
    timings = read_jsonl(os.path.join(run_dir, "tool_timings.jsonl"))

    t0 = float(meta["start_epoch"])
    e2e = meta.get("shell_e2e_sec")
    if e2e is None:
        e2e = (result.get("duration_ms") or 0) / 1000.0
    if not e2e:
        return skip("missing shell_e2e_sec")
    t1 = t0 + float(e2e)

    # ---- stream pass (main thread only for timing) ----
    use_ts, use_name, res_ts, res_err, res_txt = {}, {}, {}, {}, {}
    msgs = {}  # message.id -> {"ts": [], "tool_ids": [], "blocks": n} (ordered)
    n_sub_events = 0
    agent_calls = 0
    model_id = client_version = None
    for ev in stream:
        if ev.get("type") == "system" and ev.get("subtype") == "init":
            model_id = ev.get("model")
            client_version = ev.get("claude_code_version")
        if ev.get("parent_tool_use_id"):
            n_sub_events += 1
            continue
        t = parse_iso_ts(ev.get("timestamp"))
        if t is None:
            continue
        msg = ev.get("message") or {}
        content = msg.get("content")
        if ev.get("type") == "assistant" and isinstance(content, list):
            m = msgs.setdefault(msg.get("id") or ev.get("uuid"), {"ts": [], "tool_ids": [], "blocks": 0})
            m["ts"].append(t)
            m["blocks"] += max(1, len(content))
            for b in content:
                if isinstance(b, dict) and b.get("type") == "tool_use":
                    use_ts[b["id"]] = t
                    use_name[b["id"]] = b.get("name", "")
                    m["tool_ids"].append(b["id"])
                    if b.get("name") in SUBAGENT_TOOLS:
                        agent_calls += 1
        elif ev.get("type") == "user" and isinstance(content, list):
            for b in content:
                if isinstance(b, dict) and b.get("type") == "tool_result":
                    res_ts[b["tool_use_id"]] = t
                    res_err[b["tool_use_id"]] = bool(b.get("is_error"))
                    if b.get("is_error"):
                        c = b.get("content")
                        res_txt[b["tool_use_id"]] = c if isinstance(c, str) else " ".join(
                            x.get("text", "") for x in (c or []) if isinstance(x, dict))

    spawned = ((result.get("subagent_stats") or {}).get("spawned")) or 0
    subagent_present = spawned > 0 or agent_calls > 0

    # ---- hooks ----
    pre, post, hook_name = {}, {}, {}
    for e in timings:
        k = e.get("tool_use_id")
        if not k or e.get("ts") is None:
            continue
        hook_name[k] = e.get("tool_name", "")
        if e.get("phase") == "PreToolUse":
            pre[k] = e["ts"]
        else:
            post[k] = e["ts"]
    unpaired_pre_ids = [k for k in pre if k not in post]
    unpaired_post = [k for k in post if k not in pre]

    # ---- MCP intervals (Sigma and union) ----
    mcp_ids = {k for k, n in use_name.items() if n.startswith("mcp__")} | set(pre)
    mcp_raw, hung, failed_unpaired, sources = [], [], [], {"hook": 0, "hook_pre+stream": 0, "stream": 0, "hung": 0}
    mcp_detail = {}
    for k in mcp_ids:
        if k in pre and k in post:
            a, b, src = pre[k], post[k], "hook"
        elif k in pre and k in res_ts:
            a, b, src = pre[k], res_ts[k], "hook_pre+stream"
            failed_unpaired.append(k)
            if b - a >= HUNG_SEC:
                hung.append(k)
        elif k in use_ts and k in res_ts:
            a, b, src = use_ts[k], res_ts[k], "stream"
        else:
            a = pre.get(k, use_ts.get(k))
            b, src = t1, "hung"  # no end anywhere: runs to end of window
            hung.append(k)
        sources[src] += 1
        c = clip((a, b), t0, t1)
        if c:
            mcp_raw.append(c)
            mcp_detail[k] = c
    # Local tools: non-MCP, stream tool_use -> tool_result (never dropped if unpaired: to t1)
    loc_raw, local_unpaired = [], 0
    for k, a in use_ts.items():
        if k in mcp_ids:
            continue
        b = res_ts.get(k)
        if b is None:
            b = t1
            local_unpaired += 1
        c = clip((a, b), t0, t1)
        if c:
            loc_raw.append(c)

    # ---- model spans (1.2) ----
    ends = sorted(res_ts.values())
    spans, turns, prev = [], [], t0
    # Turn 1 starts at the first assistant event, NOT at t0: t0 -> first event is process/MCP start-up
    # plus the first request's wait to first byte, reported as `startup_sec` and left in `unattributed`.
    # Consequence: model time is a slight LOWER bound (the true first-turn wait is dropped).
    first_ev = min((min(m["ts"]) for m in msgs.values()), default=t0)
    for mid, m in msgs.items():
        f, last = min(m["ts"]), max(m["ts"])
        k = bisect.bisect_right(ends, f) - 1
        s = max(ends[k] if k >= 0 else first_ev, prev)
        s = min(s, last)
        spans.append((s, last))
        turns.append({"message_id": mid, "start": s, "end": last, "blocks": m["blocks"],
                      "tool_use_ids": m["tool_ids"]})
        prev = max(prev, last)
    M_raw = [c for c in (clip(s, t0, t1) for s in spans) if c]

    M, Tm, Tl = union(M_raw), union(mcp_raw), union(loc_raw)
    Tall = union(Tm + Tl)
    buckets = sweep(t0, t1, M, Tm, Tl)
    total = sum(buckets.values())

    for t in turns:
        seg = clip((t["start"], t["end"]), t0, t1)
        t["streaming_overlap_sec"] = round(intersect_len([seg], Tall), 3) if seg else 0.0
        t["start"] = round(t["start"] - t0, 3)
        t["end"] = round(t["end"] - t0, 3)

    res.update({
        "e2e_sec": float(e2e),
        "buckets_sec": {k: round(v, 3) for k, v in buckets.items()},
        "buckets_pct": {k: round(100 * v / e2e, 2) for k, v in buckets.items()},
        "bucket_sum_sec": round(total, 3),
        "work": {
            "duration_api_sec": round((result.get("duration_api_ms") or 0) / 1000.0, 3),
            "model_union_sec": round(length(M), 3),
            "startup_sec": round(max(0.0, min(first_ev, t1) - t0), 3),
            "mcp_sum_sec": round(sum(b - a for a, b in mcp_raw), 3),
            "mcp_union_sec": round(length(Tm), 3),
            "local_union_sec": round(length(Tl), 3),
            "model_mcp_intersection_sec": round(intersect_len(M, Tm), 3),
        },
        "mcp_interval_sources": sources,
        "turns": turns,
    })
    gaps = dispatch_gaps([a for a, _ in mcp_detail.values()], union(M + Tm + Tl))
    allowance = sum(min(g, DISPATCH_ALLOWANCE_SEC) for g in gaps)
    unexplained = max(0.0, buckets["unattributed"] - allowance)
    res["work"]["mcp_calls"] = len(gaps)
    res["work"]["dispatch_gap_sec"] = round(sum(gaps), 3)
    res["work"]["dispatch_gaps_nonzero"] = sum(1 for g in gaps if g > 1e-3)
    res["work"]["dispatch_allowance_sec"] = round(allowance, 3)
    res["work"]["unexplained_sec"] = round(unexplained, 3)
    coverage = 1 - buckets["unattributed"] / e2e
    coverage_adj = 1 - unexplained / e2e
    low_cov = unexplained > UNATTRIBUTED_FLOOR_SEC and coverage_adj < COVERAGE_MIN
    res["coverage"] = round(coverage, 4)
    res["coverage_adjusted"] = round(coverage_adj, 4)
    f = res["flags"]
    f["subagent_present"] = subagent_present
    f["subagent_events"] = n_sub_events
    f["unpaired_pre"] = len(unpaired_pre_ids)
    f["unpaired_post"] = len(unpaired_post)
    f["failed_or_hung_mcp"] = len(failed_unpaired) + len(hung)
    f["hung_mcp"] = len(hung)
    f["local_unpaired"] = local_unpaired
    err_ids = [k for k, v in res_err.items() if v]
    kinds = {"harness_induced": 0, "server": 0, "local_other": 0}
    for k in err_ids:
        if HARNESS_ERR_RE.search(res_txt.get(k, "")):
            kinds["harness_induced"] += 1
        elif use_name.get(k, "").startswith("mcp__"):
            kinds["server"] += 1
        else:
            kinds["local_other"] += 1
    f["is_error_results"] = len(err_ids)
    f["is_error_harness_induced"] = kinds["harness_induced"]
    f["is_error_server"] = kinds["server"]
    f["is_error_local_other"] = kinds["local_other"]
    f["low_coverage"] = low_cov
    f["client_version"] = client_version
    f["model_id"] = model_id
    f["terminal_reason"] = result.get("terminal_reason")
    reasons = []
    if subagent_present:
        reasons.append("subagent_present")
    if hung:
        reasons.append("hung_mcp_call")
    if f["low_coverage"]:
        reasons.append("unexplained>%gs&coverage_adjusted<%g" % (UNATTRIBUTED_FLOOR_SEC, COVERAGE_MIN))
    res["decomposable"] = not subagent_present
    res["eligible"] = not reasons
    res["ineligible_reasons"] = reasons
    return res


# ---- CLI --------------------------------------------------------------------
def fmt_row(r):
    """Format one decomposition result as a single human-readable table row."""
    if r["status"] != "ok":
        return f"{r['run'][:46]:46} SKIP ({r['skip_reason']})"
    b = r["buckets_sec"]
    w = r["work"]
    flags = ",".join(r["ineligible_reasons"]) or "-"
    if r["flags"]["unpaired_pre"]:
        flags += f" unpaired_pre={r['flags']['unpaired_pre']}"
    return (f"{r['run'][:46]:46} E2E={r['e2e_sec']:6.0f} model={b['model_only']:6.0f} "
            f"conc={b['concurrent']:5.0f} mcp={b['mcp_only']:5.0f} loc={b['local_only']:5.0f} "
            f"unattr={b['unattributed']:5.0f} sum={r['bucket_sum_sec']:6.0f} | "
            f"api={w['duration_api_sec']:5.0f} mcpS={w['mcp_sum_sec']:4.0f} mcpU={w['mcp_union_sec']:4.0f} "
            f"M∩T={w['model_mcp_intersection_sec']:4.0f} | {flags}")


def run_dirs(root):
    """List the run directories directly under `root`, sorted by name."""
    return [os.path.join(root, d) for d in sorted(os.listdir(root))
            if os.path.isdir(os.path.join(root, d))]


def main(argv=None):
    """Command-line entry point."""
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("run_dir", nargs="?", help="a single run directory")
    ap.add_argument("--batch", metavar="DIR", help="decompose every run dir under DIR (e.g. out)")
    ap.add_argument("--json", action="store_true", help="emit JSON (batch: omit per-turn tables)")
    ap.add_argument("--turns", action="store_true", help="with --batch --json keep per-turn tables")
    ap.add_argument("--write", action="store_true", help="single run: write time_decomposition.json into run_dir")
    a = ap.parse_args(argv)
    if bool(a.run_dir) == bool(a.batch):
        ap.error("give exactly one of <run_dir> or --batch DIR")
    if a.batch:
        out = [decompose(d) for d in run_dirs(a.batch)]
        if a.json:
            if not a.turns:
                for r in out:
                    r.pop("turns", None)
            print(json.dumps(out, indent=2))
        else:
            for r in out:
                print(fmt_row(r))
        return 0
    r = decompose(a.run_dir)
    if a.write and r["status"] == "ok":
        with open(os.path.join(a.run_dir, "time_decomposition.json"), "w") as f:
            json.dump(r, f, indent=2)
    if a.json:
        print(json.dumps(r, indent=2))
    else:
        print(fmt_row(r))
    return 0


if __name__ == "__main__":
    sys.exit(main())
