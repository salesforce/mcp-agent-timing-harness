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
"""Deterministic fake MCP server (stdio, newline-delimited JSON-RPC 2.0). Stdlib only.

Tools (defaults; override/extend with --config JSON):
  echo      fixed latency, small payload
  slow      latency_ms default 1000
  payload   returns `bytes` (arg) of text, fixed latency
  blob      blob(bytes): returns exactly `bytes` chars (truncation path, e.g. >23K)
  fail      returns JSON-RPC error after latency
  fail_tool returns result with isError=true
  hang      never responds (sleeps `hang_s`, default forever)

--serial      one request handled at a time (mimics a queueing gateway: later calls include queue wait)
--concurrent  each request on its own thread (no queue)  [default]
--log FILE    JSONL ground truth: {id,tool,recv,start,end,queue_wait_ms} in epoch seconds
Any tool call may pass args latency_ms / bytes to override its configured values.
"""
import argparse
import json
import sys
import threading
import time

DEFAULT_TOOLS = {
    "echo":      {"latency_ms": 50,   "payload_bytes": 64},
    "slow":      {"latency_ms": 1000, "payload_bytes": 64},
    "payload":   {"latency_ms": 100,  "payload_bytes": 4096},
    "blob":      {"latency_ms": 100,  "payload_bytes": 30000},
    "fail":      {"latency_ms": 100,  "behavior": "rpc_error"},
    "fail_tool": {"latency_ms": 100,  "behavior": "tool_error"},
    "hang":      {"latency_ms": 0,    "behavior": "hang"},
}
SCHEMA = {"type": "object", "properties": {
    "latency_ms": {"type": "number"}, "bytes": {"type": "number"}}}


def make_text(n):
    """Return a deterministic string of exactly `n` characters."""
    unit = "0123456789abcdef"
    return (unit * (n // 16 + 1))[:n]


class Server:
    """Minimal newline-delimited JSON-RPC MCP server with deterministic synthetic tools."""

    def __init__(self, tools, serial, log_path):
        self.tools, self.serial, self.log_path = tools, serial, log_path
        self.out_lock = threading.Lock()
        self.queue_lock = threading.Lock()  # held for whole call in --serial
        self.log_lock = threading.Lock()

    def send(self, obj):
        """Write one JSON-RPC message to stdout (thread-safe)."""
        with self.out_lock:
            sys.stdout.write(json.dumps(obj) + "\n")
            sys.stdout.flush()

    def log(self, rec):
        """Append a server-side ground-truth record to the log file, if one was requested."""
        if self.log_path:
            with self.log_lock, open(self.log_path, "a") as f:
                f.write(json.dumps(rec) + "\n")

    def tools_list(self):
        """Return the tool descriptors advertised by tools/list."""
        return [{"name": n, "description": f"fake tool {n}: {json.dumps(c)}",
                 "inputSchema": SCHEMA} for n, c in self.tools.items()]

    def run_tool(self, rid, name, args):
        """Execute one tool call (sleeping, failing or hanging as configured) and send its response."""
        recv = time.time()
        cfg = self.tools.get(name)
        if cfg is None:
            return self.send({"jsonrpc": "2.0", "id": rid,
                              "error": {"code": -32602, "message": f"unknown tool {name}"}})
        if self.serial:
            self.queue_lock.acquire()
        try:
            start = time.time()
            lat = args.get("latency_ms", cfg.get("latency_ms", 0)) / 1000.0
            beh = cfg.get("behavior", "ok")
            if beh == "hang":
                time.sleep(cfg.get("hang_s", 10**6))
            time.sleep(lat)
            n = int(args.get("bytes", cfg.get("payload_bytes", 0)))
            if beh == "rpc_error":
                resp = {"jsonrpc": "2.0", "id": rid,
                        "error": {"code": -32000, "message": "fake failure"}}
            else:
                resp = {"jsonrpc": "2.0", "id": rid, "result": {
                    "content": [{"type": "text", "text": make_text(n)}],
                    "isError": beh == "tool_error"}}
            end = time.time()
            self.send(resp)
            self.log({"id": rid, "tool": name, "recv": recv, "start": start, "end": end,
                      "queue_wait_ms": round((start - recv) * 1000, 1), "bytes": n})
        finally:
            if self.serial:
                self.queue_lock.release()

    def handle(self, msg):
        """Dispatch one incoming JSON-RPC message."""
        method, rid = msg.get("method"), msg.get("id")
        if method == "initialize":
            self.send({"jsonrpc": "2.0", "id": rid, "result": {
                "protocolVersion": msg.get("params", {}).get("protocolVersion", "2025-03-26"),
                "capabilities": {"tools": {}},
                "serverInfo": {"name": "fake-mcp", "version": "0.1"}}})
        elif method == "tools/list":
            self.send({"jsonrpc": "2.0", "id": rid, "result": {"tools": self.tools_list()}})
        elif method == "ping":
            self.send({"jsonrpc": "2.0", "id": rid, "result": {}})
        elif method == "tools/call":
            p = msg.get("params", {})
            threading.Thread(target=self.run_tool, daemon=True,
                             args=(rid, p.get("name"), p.get("arguments") or {})).start()
        elif rid is not None:
            self.send({"jsonrpc": "2.0", "id": rid,
                       "error": {"code": -32601, "message": f"method not found: {method}"}})
        # notifications: ignore

    def serve(self):
        """Read requests from stdin until EOF, handling each call on its own thread."""
        for line in sys.stdin:
            line = line.strip()
            if line:
                try:
                    self.handle(json.loads(line))
                except json.JSONDecodeError:
                    pass


def main():
    """Command-line entry point."""
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    g = ap.add_mutually_exclusive_group()
    g.add_argument("--serial", action="store_true")
    g.add_argument("--concurrent", action="store_true")
    ap.add_argument("--config", help="JSON {tool: {latency_ms,payload_bytes,behavior,hang_s}} merged over defaults")
    ap.add_argument("--log")
    a = ap.parse_args()
    tools = {k: dict(v) for k, v in DEFAULT_TOOLS.items()}
    if a.config:
        for k, v in json.load(open(a.config)).items():
            tools.setdefault(k, {}).update(v)
    Server(tools, a.serial, a.log).serve()


if __name__ == "__main__":
    main()
