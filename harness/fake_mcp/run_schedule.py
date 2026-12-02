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
"""Replay a fixed call schedule against server.py and emit per-call client-side timings.

Schedule JSON: {"steps":[{"at_ms":0,"calls":[{"tool":"slow","args":{"latency_ms":500}}, ...]}, ...]}
All calls in a step are issued at the same instant (a parallel batch). A step starts at
t0 + at_ms. Output JSONL (one line per call, epoch seconds):
  {"step","idx","tool","t_pre","t_post","latency_ms","ok","timeout"}
Usage: run_schedule.py SCHEDULE.json [--serial|--concurrent] [--config C.json] [--out F] [--timeout-s 30]
"""
import argparse
import json
import os
import subprocess
import sys
import threading
import time

HERE = os.path.dirname(os.path.abspath(__file__))


class Client:
    """Stdio JSON-RPC client that spawns the synthetic server as a subprocess."""

    def __init__(self, extra):
        self.p = subprocess.Popen([sys.executable, os.path.join(HERE, "server.py")] + extra,
                                  stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, bufsize=1)
        self.waiters, self.lock, self.next_id = {}, threading.Lock(), 1
        threading.Thread(target=self._read, daemon=True).start()

    def _read(self):
        for line in self.p.stdout:
            m = json.loads(line)
            with self.lock:
                w = self.waiters.pop(m.get("id"), None)
            if w:
                w[1].update(m)
                w[1]["_t"] = time.time()
                w[0].set()

    def request(self, method, params=None, timeout=30):
        """Send a request and wait for its response; return (t_sent, t_received, response, timed_out)."""
        with self.lock:
            rid = self.next_id
            self.next_id += 1
            ev, box = threading.Event(), {}
            self.waiters[rid] = (ev, box)
        self.p.stdin.write(json.dumps({"jsonrpc": "2.0", "id": rid, "method": method, "params": params or {}}) + "\n")
        self.p.stdin.flush()
        t_pre = time.time()
        ok = ev.wait(timeout)
        return t_pre, (box.get("_t") if ok else time.time()), box, not ok

    def notify(self, method):
        """Send a JSON-RPC notification (no response expected)."""
        self.p.stdin.write(json.dumps({"jsonrpc": "2.0", "method": method}) + "\n")
        self.p.stdin.flush()

    def close(self):
        """Terminate the server subprocess."""
        try:
            self.p.stdin.close()
            self.p.terminate()
            self.p.wait(2)
        except Exception:
            pass


def run(schedule, extra, timeout_s=30):
    """Replay a schedule against the server and return per-call timing results."""
    c = Client(extra)
    c.request("initialize", {"protocolVersion": "2025-03-26", "capabilities": {}})
    c.notify("notifications/initialized")
    t0, results, rlock, threads = time.time(), [], threading.Lock(), []

    def one(si, ci, call):
        params = {"name": call["tool"], "arguments": call.get("args", {})}
        t_pre, t_post, box, to = c.request("tools/call", params, timeout_s)
        ok = (not to) and "error" not in box and not box.get("result", {}).get("isError")
        with rlock:
            results.append({"step": si, "idx": ci, "tool": call["tool"], "t_pre": t_pre, "t_post": t_post,
                            "latency_ms": round((t_post - t_pre) * 1000, 1), "ok": ok, "timeout": to})

    for si, step in enumerate(schedule["steps"]):
        time.sleep(max(0, t0 + step.get("at_ms", 0) / 1000 - time.time()))
        for ci, call in enumerate(step["calls"]):
            t = threading.Thread(target=one, args=(si, ci, call))
            t.start()
            threads.append(t)
    for t in threads:
        t.join()
    c.close()
    return sorted(results, key=lambda r: (r["step"], r["idx"]))


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("schedule")
    ap.add_argument("--out")
    ap.add_argument("--timeout-s", type=float, default=30)
    ap.add_argument("--config")
    ap.add_argument("--log")
    g = ap.add_mutually_exclusive_group()
    g.add_argument("--serial", action="store_true")
    g.add_argument("--concurrent", action="store_true")
    a = ap.parse_args()
    extra = ((["--serial"] if a.serial else [])
             + (["--config", a.config] if a.config else [])
             + (["--log", a.log] if a.log else []))
    res = run(json.load(open(a.schedule)), extra, a.timeout_s)
    out = open(a.out, "w") if a.out else sys.stdout
    for r in res:
        out.write(json.dumps(r) + "\n")
