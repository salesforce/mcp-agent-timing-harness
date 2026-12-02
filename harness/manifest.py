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
manifest.py — per-run environment manifest + drift check.

  write:  manifest.py write RUN_DIR [--skill-dir D] [--wrapper FILE]
                       [--config-script FILE] [--tools-list FILE]
                       [--server-env LABEL]
          Reads RUN_DIR/stream.jsonl (system:init event) and writes
          RUN_DIR/run_manifest.json.
  check:  manifest.py --check RUN_DIR --expected PINNED.json
          Exit 0 if every key present in PINNED matches, 1 on any deviation,
          2 on usage/IO error. PINNED is a manifest (or subset of one); keys
          that are absent or null in PINNED are not checked. Dict values (e.g.
          "mcp_servers") compare exactly; use a list of allowed values under
          "allowed" for set membership, e.g. {"allowed": {"model_id": [...]}}.

Never records env values or tokens: only a hash of the wrapper and
config-script FILES, key names, and an operator-supplied --server-env label.
--wrapper names a launcher or adapter file placed between client and server;
--config-script names the script that builds the run's client configuration.
"""
import argparse
import hashlib
import json
import os
import sys


def sha256_file(path):
    """Return the hex SHA-256 of the file at `path`."""
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 16), b""):
            h.update(chunk)
    return h.hexdigest()


def sha256_dir(path):
    """Content hash of a directory tree: sorted relative paths + file bytes."""
    h = hashlib.sha256()
    for root, dirs, files in os.walk(path):
        dirs[:] = sorted(d for d in dirs if d not in (".git", "__pycache__"))
        for fn in sorted(files):
            fp = os.path.join(root, fn)
            h.update(os.path.relpath(fp, path).encode() + b"\0")
            with open(fp, "rb") as f:
                h.update(f.read())
            h.update(b"\0")
    return h.hexdigest()


def hash_tools_list(path):
    """Hash of name+description+inputSchema per tool, order-independent.
    Accepts a tools/list result ({"tools":[...]}), a JSON-RPC envelope
    ({"result":{"tools":[...]}}), or a bare list."""
    with open(path) as f:
        data = json.load(f)
    if isinstance(data, dict) and "result" in data:
        data = data["result"]
    tools = data.get("tools", []) if isinstance(data, dict) else data
    canon = sorted(
        json.dumps({"name": t.get("name"), "description": t.get("description"),
                    "inputSchema": t.get("inputSchema")}, sort_keys=True)
        for t in tools
    )
    return hashlib.sha256("\n".join(canon).encode()).hexdigest(), len(tools)


def read_init(stream_path):
    """Return the first system:init event of a stream.jsonl file, or None."""
    try:
        with open(stream_path) as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    ev = json.loads(line)
                except Exception:
                    continue
                if ev.get("type") == "system" and ev.get("subtype") == "init":
                    return ev
    except FileNotFoundError:
        pass
    return None


def build(run_dir, skill_dir=None, wrapper=None, tools_list=None, server_env=None, config_script=None):
    """Build the manifest dict for a run directory (see module docstring)."""
    init = read_init(os.path.join(run_dir, "stream.jsonl"))
    m = {"schema": 1, "init_found": init is not None}
    init = init or {}
    skills = init.get("skills")
    m.update({
        "claude_code_version": init.get("claude_code_version"),
        "model_id": init.get("model"),
        "tool_count": len(init["tools"]) if isinstance(init.get("tools"), list) else None,
        "mcp_server_count": len(init["mcp_servers"]) if isinstance(init.get("mcp_servers"), list) else None,
        "mcp_servers": (sorted(s.get("name", "") for s in init["mcp_servers"] if isinstance(s, dict))
                        if isinstance(init.get("mcp_servers"), list) else None),
        "skill_count": len(skills) if isinstance(skills, list) else None,
        "skill_sha": sha256_dir(skill_dir) if skill_dir and os.path.isdir(skill_dir) else None,
        "wrapper_sha": sha256_file(wrapper) if wrapper and os.path.isfile(wrapper) else None,
        # Hash of the script that builds the run's client configuration (its permission
        # allow list shapes what the agent may do), so a change is visible to the
        # comparison guard. Hashed at write time; a throwaway config may be deleted later.
        "config_script_sha": (sha256_file(config_script)
                              if config_script and os.path.isfile(config_script) else None),
        "tool_description_hash": None,
        "tools_list_count": None,
        "server_environment": server_env,
    })
    if tools_list and os.path.isfile(tools_list):
        m["tool_description_hash"], m["tools_list_count"] = hash_tools_list(tools_list)
    return m


def check(manifest, expected):
    """Return list of human-readable deviations (empty = OK)."""
    bad = []
    for k, want in expected.items():
        if k in ("schema", "allowed") or want is None:
            continue
        got = manifest.get(k)
        if got != want:
            bad.append(f"{k}: expected {want!r}, got {got!r}")
    for k, opts in (expected.get("allowed") or {}).items():
        if manifest.get(k) not in opts:
            bad.append(f"{k}: {manifest.get(k)!r} not in allowed {opts!r}")
    if manifest.get("init_found") is False:
        bad.append("init_found: no system:init event in stream.jsonl")
    return bad


def main(argv=None):
    """Command-line entry point; returns a process exit code."""
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("cmd_or_dir", help="'write' or, with --check, the run dir")
    ap.add_argument("run_dir", nargs="?")
    ap.add_argument("--check", action="store_true")
    ap.add_argument("--expected")
    ap.add_argument("--skill-dir")
    ap.add_argument("--wrapper")
    ap.add_argument("--config-script")
    ap.add_argument("--tools-list")
    ap.add_argument("--server-env")
    a = ap.parse_args(argv)

    try:
        if a.check:
            run_dir = a.run_dir or a.cmd_or_dir
            if not a.expected:
                print("--check requires --expected", file=sys.stderr)
                return 2
            with open(os.path.join(run_dir, "run_manifest.json")) as f:
                manifest = json.load(f)
            with open(a.expected) as f:
                expected = json.load(f)
            bad = check(manifest, expected)
            for b in bad:
                print(f"MANIFEST DEVIATION: {b}", file=sys.stderr)
            print("MANIFEST: " + ("OK" if not bad else f"REJECTED ({len(bad)} deviation(s))"))
            return 1 if bad else 0
        if a.cmd_or_dir != "write" or not a.run_dir:
            ap.error("usage: manifest.py write RUN_DIR [...] | manifest.py --check RUN_DIR --expected F")
        m = build(a.run_dir, a.skill_dir, a.wrapper, a.tools_list, a.server_env, a.config_script)
        out = os.path.join(a.run_dir, "run_manifest.json")
        with open(out, "w") as f:
            json.dump(m, f, indent=2, sort_keys=True)
            f.write("\n")
        print(f"manifest: wrote {out}")
        return 0
    except (OSError, ValueError) as e:
        print(f"manifest: error: {e}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
