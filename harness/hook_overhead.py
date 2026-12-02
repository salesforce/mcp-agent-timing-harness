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
"""Timing-hook overhead versus a reference clock (the fake MCP server's own log).

Inputs (one run dir): tool_timings.jsonl (hook), server_truth.jsonl (fake server --log),
stream.jsonl (client stream with ISO timestamps). Stdlib only.

Joins (stated, not hidden):
  hook <-> stream : exact, by tool_use_id.
  hook <-> server : server log has no tool_use_id, so match by ORDER within each tool name
                    (i-th hook Pre of tool X <-> i-th server record of X, both sorted by time).
                    Calls the server never logged (e.g. `hang`, which never finishes) stay
                    unmatched. Within a parallel batch of identical calls the order can swap;
                    that only exchanges offsets among identical calls.
Per matched call (ms):
  pre_lead  = server.recv - hook Pre ts          (hook stamps BEFORE the server sees the call)
  post_lag  = hook closing ts - server.end       (closing = PostToolUse or PostToolUseFailure)
  interval_delta = (closing - Pre) - (server.end - server.start)   hook-observed minus server
Clock check (ms, signed): hook Pre - stream tool_use ts; hook closing - stream tool_result ts.
"""
import argparse
import json
import os
import statistics
import sys
from datetime import datetime

CLOSING = ("PostToolUse", "PostToolUseFailure")


def _jsonl(path):
    out = []
    if os.path.exists(path):
        for line in open(path):
            line = line.strip()
            if line:
                try:
                    out.append(json.loads(line))
                except json.JSONDecodeError:
                    pass
    return out


def _iso(s):
    return datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()


def pctl(xs, p):
    """Linear-interpolated percentile `p` (0-100) of a list; None if empty."""
    if not xs:
        return None
    xs = sorted(xs)
    k = (len(xs) - 1) * p / 100.0
    lo, hi = int(k), min(int(k) + 1, len(xs) - 1)
    return xs[lo] + (xs[hi] - xs[lo]) * (k - lo)


def stats(xs):
    """Summary statistics (n, median, p95, max, min) of a list of numbers."""
    if not xs:
        return {"n": 0}
    return {"n": len(xs), "median": round(statistics.median(xs), 2),
            "p95": round(pctl(xs, 95), 2), "max": round(max(xs), 2), "min": round(min(xs), 2)}


def union_len(intervals):
    """Total length of the union of (start, end) intervals."""
    total, cur_s, cur_e = 0.0, None, None
    for s, e in sorted(intervals):
        if cur_e is None or s > cur_e:
            if cur_e is not None:
                total += cur_e - cur_s
            cur_s, cur_e = s, e
        else:
            cur_e = max(cur_e, e)
    if cur_e is not None:
        total += cur_e - cur_s
    return total


def load_stream_calls(stream_path, prefix="mcp__fake__"):
    """tool_use_id -> {name, input, t_use, t_result} from the client stream (ISO timestamps)."""
    calls = {}
    for ev in _jsonl(stream_path):
        ts = ev.get("timestamp")
        content = (ev.get("message") or {}).get("content")
        if not ts or not isinstance(content, list):
            continue
        t = _iso(ts)
        for b in content:
            if not isinstance(b, dict):
                continue
            if (ev.get("type") == "assistant" and b.get("type") == "tool_use"
                    and str(b.get("name", "")).startswith(prefix)):
                calls[b["id"]] = {"name": b["name"], "input": b.get("input") or {}, "t_use": t, "t_result": None}
            elif ev.get("type") == "user" and b.get("type") == "tool_result" and b.get("tool_use_id") in calls:
                calls[b["tool_use_id"]]["t_result"] = t
    return calls


def build_calls(timings, server, stream_calls):
    """One dict per hook-observed call, in Pre order, joined to server + stream."""
    pre, close = {}, {}
    for r in timings:
        tid = r.get("tool_use_id")
        if r.get("phase") == "PreToolUse":
            pre[tid] = r
        elif r.get("phase") in CLOSING:
            close[tid] = r
    ordered = sorted(pre.values(), key=lambda r: r["ts"])
    srv_by_tool = {}
    for s in sorted(server, key=lambda s: s["recv"]):
        srv_by_tool.setdefault(s["tool"], []).append(s)
    seen = {}
    calls = []
    for p in ordered:
        tool = p["tool_name"].split("__", 2)[-1]
        i = seen.get(tool, 0)
        seen[tool] = i + 1
        srv = srv_by_tool.get(tool, [])
        s = srv[i] if i < len(srv) else None
        c = close.get(p["tool_use_id"])
        sc = stream_calls.get(p["tool_use_id"], {})
        calls.append({"id": p["tool_use_id"], "tool": tool, "pre": p["ts"],
                      "close": c["ts"] if c else None, "close_phase": c["phase"] if c else None,
                      "srv": s, "latency_arg": (sc.get("input") or {}).get("latency_ms"),
                      "t_use": sc.get("t_use"), "t_result": sc.get("t_result")})
    return calls


def level_of(c):
    """Latency level label for a call (tool name, with the requested latency for the slow tool)."""
    if c["tool"] == "slow":
        return "slow@%s" % (c["latency_arg"] if c["latency_arg"] is not None else "?")
    return c["tool"]


def per_level(calls):
    """Group calls by latency level and summarize hook-versus-server timing offsets."""
    groups = {}
    for c in calls:
        s = c["srv"]
        if not s or c["close"] is None or "end" not in s:
            continue
        g = groups.setdefault(level_of(c), {"pre_lead": [], "post_lag": [], "delta": [], "srv_ms": [], "hook_ms": []})
        g["pre_lead"].append((s["recv"] - c["pre"]) * 1000)
        g["post_lag"].append((c["close"] - s["end"]) * 1000)
        hook_ms, srv_ms = (c["close"] - c["pre"]) * 1000, (s["end"] - s["start"]) * 1000
        g["hook_ms"].append(hook_ms)
        g["srv_ms"].append(srv_ms)
        g["delta"].append(hook_ms - srv_ms)
    return {k: {m: stats(v) for m, v in g.items()} for k, g in sorted(groups.items())}


def batches(calls, size=3, latency=400):
    """Parallel batches = consecutive groups of `size` slow@latency calls in Pre order."""
    sel = [c for c in calls if c["tool"] == "slow" and c["latency_arg"] == latency and c["srv"] and c["close"]]
    out = []
    for i in range(0, len(sel) - size + 1, size):
        g = sel[i:i + size]
        hook_u = union_len([(c["pre"], c["close"]) for c in g]) * 1000
        srv_u = union_len([(c["srv"]["recv"], c["srv"]["end"]) for c in g]) * 1000
        out.append({"hook_union_ms": round(hook_u, 1), "server_union_ms": round(srv_u, 1),
                    "pre_gaps_ms": [round((g[j + 1]["pre"] - g[j]["pre"]) * 1000, 1) for j in range(len(g) - 1)],
                    "server_recv_gaps_ms": [round((g[j + 1]["srv"]["recv"] - g[j]["srv"]["recv"]) * 1000, 1)
                                            for j in range(len(g) - 1)],
                    "queue_wait_ms": [round(c["srv"].get("queue_wait_ms", 0), 1) for c in g],
                    "server_ms": [round((c["srv"]["end"] - c["srv"]["start"]) * 1000, 1) for c in g]})
    return out


def closing_summary(calls):
    """Count which hook event closed each failure-prone call, and any unpaired Pre events."""
    res = {}
    for c in calls:
        if c["tool"] in ("fail", "fail_tool", "blob", "hang"):
            r = res.setdefault(c["tool"], {"n": 0, "closing": {}, "unpaired_pre": 0})
            r["n"] += 1
            if c["close_phase"] is None:
                r["unpaired_pre"] += 1
            else:
                r["closing"][c["close_phase"]] = r["closing"].get(c["close_phase"], 0) + 1
    return res


def clock_offsets(calls):
    """Offsets between hook timestamps and stream timestamps, in milliseconds."""
    pre_off, close_off = [], []
    for c in calls:
        if c["t_use"] is not None:
            pre_off.append((c["pre"] - c["t_use"]) * 1000)
        if c["t_result"] is not None and c["close"] is not None:
            close_off.append((c["close"] - c["t_result"]) * 1000)
    return {"hook_pre_minus_stream_tool_use": stats(pre_off),
            "hook_close_minus_stream_tool_result": stats(close_off)}


def analyze(run_dir):
    """Compute the hook-overhead report for a run directory."""
    timings = _jsonl(os.path.join(run_dir, "tool_timings.jsonl"))
    server = _jsonl(os.path.join(run_dir, "server_truth.jsonl"))
    stream_calls = load_stream_calls(os.path.join(run_dir, "stream.jsonl"))
    calls = build_calls(timings, server, stream_calls)
    mode = "?"
    p = os.path.join(run_dir, "server_mode.txt")
    if os.path.exists(p):
        mode = open(p).read().strip()
    return {"run": os.path.basename(run_dir.rstrip("/")), "mode": mode,
            "n_hook_calls": len(calls), "n_server_records": len(server),
            "n_matched": sum(1 for c in calls if c["srv"] and c["close"]),
            "levels": per_level(calls), "batches": batches(calls),
            "closing": closing_summary(calls), "clock": clock_offsets(calls)}


def main(argv=None):
    """Command-line entry point."""
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("run_dir")
    ap.add_argument("--json", action="store_true")
    a = ap.parse_args(argv)
    res = analyze(a.run_dir)
    print(json.dumps(res, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
