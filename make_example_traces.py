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
"""Generate synthetic, deterministic example run directories (no network, no LLM).

Tool timings come from a virtual-time replay of fake_mcp schedules (same schedule
JSON format and same --serial / --concurrent semantics as harness/fake_mcp), so the
expected values are analytic. Model "think time" between steps is drawn from a seeded
RNG. File shapes mirror what the real harness writes: stream.jsonl, tool_timings.jsonl,
run_meta.json, result.json. Stdlib only. Output is byte-for-byte reproducible.

Usage: make_example_traces.py [--out DIR]   (default: example-traces)
"""
import argparse
import datetime
import json
import math
import os
import random
import shutil
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = HERE  # repository root: this file sits beside harness/
sys.path.insert(0, os.path.join(ROOT, "harness", "fake_mcp"))
from server import DEFAULT_TOOLS  # noqa: E402

START_EPOCH = 1_700_000_000  # fixed
CLIENT_TIMEOUT_S = 120.0     # client gives up on a hung call after this long
MCP_PREFIX = "mcp__fake__"
SESSION = "synthetic-session"


def r3(x):
    """Round a value to three decimals."""
    return round(x, 3)


def iso(t):
    """Format epoch seconds as a UTC ISO-8601 timestamp with millisecond precision."""
    return datetime.datetime.fromtimestamp(t, datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


# ---- virtual-time replay of a fake_mcp schedule step --------------------------
class VirtualServer:
    """Mirrors server.py: serial = one call at a time FIFO; concurrent = no queue."""

    def __init__(self, serial, tools=None, overrides=None):
        self.serial = serial
        self.tools = {k: dict(v) for k, v in DEFAULT_TOOLS.items()}
        for k, v in (overrides or {}).items():
            self.tools.setdefault(k, {}).update(v)
        self.busy_until = 0.0

    def call(self, name, args, t_issue):
        """Return dict(start, end, ok, timeout, kind, bytes). end=None if never replies."""
        cfg = self.tools[name]
        beh = cfg.get("behavior", "ok")
        start = max(t_issue, self.busy_until) if self.serial else t_issue
        if beh == "hang":
            if self.serial:
                self.busy_until = float("inf")
            return dict(start=start, end=None, ok=False, timeout=True, kind="hang", bytes=0)
        lat = args.get("latency_ms", cfg.get("latency_ms", 0)) / 1000.0
        end = start + lat
        if self.serial:
            self.busy_until = end
        n = int(args.get("bytes", cfg.get("payload_bytes", 0)))
        kind = {"rpc_error": "rpc_error", "tool_error": "tool_error"}.get(beh, "ok")
        return dict(start=start, end=end, ok=kind == "ok", timeout=False, kind=kind, bytes=n)


# ---- scenarios ----------------------------------------------------------------
def load_schedule(name):
    """Load a named schedule from the fake server schedules directory."""
    with open(os.path.join(ROOT, "harness", "fake_mcp", "schedules", name)) as f:
        return json.load(f)


def scenarios():
    """Return the list of synthetic scenario definitions to generate."""
    pb = load_schedule("parallel_batch.json")
    return [
        {"name": "serial-queue", "serial": True, "schedule": pb, "seed": 11},
        {"name": "concurrent", "serial": False, "schedule": pb, "seed": 12},
        {"name": "hung-call", "serial": False, "seed": 13, "schedule": {"steps": [
            {"calls": [{"tool": "echo"}]},
            {"calls": [{"tool": "hang"}]},
            {"calls": [{"tool": "echo"}]}]}},
        {"name": "failed-call", "serial": False, "seed": 14, "schedule": {"steps": [
            {"calls": [{"tool": "echo"}]},
            {"calls": [{"tool": "fail_tool"}, {"tool": "fail"}, {"local": "Read"}]},
            {"calls": [{"tool": "echo"}]}]}},
        {"name": "subagent", "serial": False, "seed": 15, "subagent": True, "schedule": {"steps": [
            {"calls": [{"tool": "echo"}]},
            {"calls": [{"local": "Task", "args": {"latency_ms": 4000}}]},
            {"calls": [{"tool": "payload"}]}]}},
    ]


def build(sc, outdir):
    """Generate one scenario run directory (stream, hook timings, server log) under `outdir`."""
    rng = random.Random(sc["seed"])
    srv = VirtualServer(sc["serial"])
    t0 = float(START_EPOCH)
    stream, timings = [], []
    sub = sc.get("subagent", False)
    cursor = t0  # end of previous tool results (start of next model turn)
    model_total = 0.0
    n_turns = 0
    uid = [0]

    def nid(prefix):
        uid[0] += 1
        return f"{prefix}_{sc['name']}_{uid[0]:03d}"

    stream.append({"type": "system", "subtype": "init", "model": "fake-model",
                   "claude_code_version": "0.0.0-synthetic", "session_id": SESSION,
                   "tools": [MCP_PREFIX + k for k in DEFAULT_TOOLS], "uuid": nid("u")})

    for si, step in enumerate(sc["schedule"]["steps"]):
        dur = r3(rng.uniform(5.0, 9.0))              # seeded model think time
        model_total += dur
        n_turns += 1
        t_end_model = r3(cursor + dur)
        mid = nid("msg")
        stream.append({"type": "assistant", "parent_tool_use_id": None, "session_id": SESSION,
                       "uuid": nid("u"), "timestamp": iso(r3(t_end_model - 0.2)),
                       "message": {"id": mid, "role": "assistant",
                                   "content": [{"type": "text", "text": f"step {si}"}]}})
        results = []
        for ci, call in enumerate(step["calls"]):
            tuid = f"toolu_{sc['name']}_{si}_{ci}"
            args = call.get("args", {})
            t_issue = r3(t_end_model + 0.05)
            if "local" in call:
                name = call["local"]
                lat = args.get("latency_ms", 40) / 1000.0
                res = dict(start=t_issue, end=t_issue + lat, ok=True, timeout=False, kind="local", bytes=0)
                is_mcp = False
            else:
                name = MCP_PREFIX + call["tool"]
                res = srv.call(call["tool"], args, t_issue)
                is_mcp = True
            stream.append({"type": "assistant", "parent_tool_use_id": None, "session_id": SESSION,
                           "uuid": nid("u"), "timestamp": iso(t_end_model),
                           "message": {"id": mid, "role": "assistant", "content": [
                               {"type": "tool_use", "id": tuid, "name": name, "input": args}]}})
            in_b = len(json.dumps(args))
            if is_mcp:
                timings.append({"ts": t_issue, "phase": "PreToolUse", "session_id": SESSION, "tool_name": name,
                                "tool_use_id": tuid, "in_bytes": in_b, "out_bytes": None, "is_error": None})
            timeout_end = t_issue + CLIENT_TIMEOUT_S
            if res["timeout"]:
                # client-side timeout: error tool_result, no Post hook (the hung-call signature)
                t_res, is_err, out_b = r3(timeout_end), True, 0
            else:
                t_res = r3(res["end"] + 0.01)
                is_err = res["kind"] in ("rpc_error", "tool_error")
                out_b = res["bytes"]
                if is_mcp:
                    phase = "PostToolUseFailure" if res["kind"] == "rpc_error" else "PostToolUse"
                    timings.append({"ts": r3(res["end"]), "phase": phase, "session_id": SESSION,
                                    "tool_name": name, "tool_use_id": tuid, "in_bytes": None,
                                    "out_bytes": out_b, "is_error": True if is_err else None})
            results.append((t_res, tuid, is_err, out_b, name))
            if sub and name == "Task":
                # events carrying parent_tool_use_id belong to the subagent: excluded from main timing
                stream.append({"type": "assistant", "parent_tool_use_id": tuid, "session_id": SESSION,
                               "uuid": nid("u"), "timestamp": iso(r3(t_issue + 1.0)),
                               "message": {"id": nid("msg_sub"), "role": "assistant", "content": [
                                   {"type": "text", "text": "subagent work"}]}})
        for t_res, tuid, is_err, out_b, name in sorted(results):
            body = "synthetic timeout" if (is_err and out_b == 0) else "x" * 0 + f"synthetic result ({out_b} bytes)"
            blk = {"type": "tool_result", "tool_use_id": tuid, "content": body}
            if is_err:
                blk["is_error"] = True
            stream.append({"type": "user", "parent_tool_use_id": None, "session_id": SESSION,
                           "uuid": nid("u"), "timestamp": iso(t_res),
                           "message": {"role": "user", "content": [blk]}})
        cursor = max(r[0] for r in results)

    final = r3(rng.uniform(4.0, 6.0))
    model_total += final
    n_turns += 1
    t_fin = r3(cursor + final)
    stream.append({"type": "assistant", "parent_tool_use_id": None, "session_id": SESSION,
                   "uuid": nid("u"), "timestamp": iso(t_fin),
                   "message": {"id": nid("msg"), "role": "assistant",
                               "content": [{"type": "text", "text": "done"}]}})
    e2e = int(math.ceil(t_fin - t0))
    result = {"type": "result", "subtype": "success", "is_error": False,
              "duration_ms": e2e * 1000, "duration_api_ms": int(round(model_total * 1000)),
              "num_turns": n_turns, "result": "synthetic fake_mcp trace complete",
              "stop_reason": "end_turn", "terminal_reason": "completed", "session_id": SESSION,
              "total_cost_usd": 0.0,
              "usage": {"input_tokens": 0, "output_tokens": 0, "cache_read_input_tokens": 0,
                        "cache_creation_input_tokens": 0},
              "subagent_stats": {"spawned": 1 if sub else 0}}
    stream.append(dict(result))
    meta = {"case": "synthetic-" + sc["name"], "model": "fake-model", "mcp_server": "fake_mcp",
            "client": "synthetic", "stamp": "20231114-221320", "claude_rc": 0,
            "shell_e2e_sec": e2e, "start_epoch": START_EPOCH}

    d = os.path.join(outdir, sc["name"])
    os.makedirs(d, exist_ok=True)
    for fn, rows in (("stream.jsonl", stream), ("tool_timings.jsonl", sorted(timings, key=lambda e: e["ts"]))):
        with open(os.path.join(d, fn), "w") as f:
            for r in rows:
                f.write(json.dumps(r, sort_keys=True) + "\n")
    for fn, obj in (("run_meta.json", meta), ("result.json", result)):
        with open(os.path.join(d, fn), "w") as f:
            json.dump(obj, f, indent=2, sort_keys=True)
            f.write("\n")
    return d


def main(argv=None):
    """Command-line entry point: generate every example run directory."""
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out", default=os.path.join(HERE, "example-traces"))
    a = ap.parse_args(argv)
    if os.path.isdir(a.out):
        shutil.rmtree(a.out)
    os.makedirs(a.out)
    for sc in scenarios():
        print("wrote", build(sc, a.out))
    return 0


if __name__ == "__main__":
    sys.exit(main())
