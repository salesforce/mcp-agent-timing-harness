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
PreToolUse / PostToolUse hook — emits one JSON line per tool-call boundary.

Claude Code invokes this with the hook event JSON on stdin. We stamp a
monotonic-ish wallclock (time.time()) and append to $TIMING_LOG (a .jsonl).
Pairing PRE+POST by (session_id, tool_name, tool_use_id) in the analyzer
yields per-tool latency and retry counts.

Registered three times in settings.json — PreToolUse, PostToolUse, PostToolUseFailure.
The event phase is taken from $HOOK_PHASE (set per matcher) with a fallback to
the payload's hook_event_name.

Never blocks a tool call: prints nothing to stdout, always exits 0, swallows
all errors (a broken instrumentation hook must not fail the run under test).
"""
import json
import os
import sys
import time


def main() -> None:
    """Read one hook event from stdin and append a timing record; never fail the client."""
    ts = time.time()
    log_path = os.environ.get("TIMING_LOG", "")
    phase = os.environ.get("HOOK_PHASE", "")

    raw = ""
    try:
        raw = sys.stdin.read()
    except Exception:
        raw = ""

    payload = {}
    if raw:
        try:
            payload = json.loads(raw)
        except Exception:
            payload = {}

    if not phase:
        phase = payload.get("hook_event_name", "unknown")

    tool_input = payload.get("tool_input", {}) or {}
    tool_response = payload.get("tool_response", {})

    # Approximate payload sizes without dumping full tool bodies into the log.
    try:
        in_bytes = len(json.dumps(tool_input))
    except Exception:
        in_bytes = -1
    try:
        out_bytes = len(json.dumps(tool_response)) if tool_response is not None else 0
    except Exception:
        out_bytes = -1

    # PostToolUse may carry an error signal; capture it if present.
    is_error = None
    if isinstance(tool_response, dict):
        is_error = tool_response.get("is_error", tool_response.get("isError"))

    # PostToolUseFailure: a failed/interrupted call has no tool_response;
    # the payload carries `error` (string) and `is_interrupt` instead. Without
    # this event a failed call leaves an unpaired PreToolUse and vanishes from
    # latency/errors. Record it as an errored closing event.
    failure_error_bytes = None
    is_interrupt = None
    if phase == "PostToolUseFailure":
        is_error = True
        is_interrupt = payload.get("is_interrupt")
        err = payload.get("error")
        try:
            failure_error_bytes = len(err if isinstance(err, str) else json.dumps(err))
        except Exception:
            failure_error_bytes = -1
        out_bytes = failure_error_bytes if failure_error_bytes is not None else 0

    record = {
        "ts": ts,
        "phase": phase,  # PreToolUse | PostToolUse | PostToolUseFailure
        "session_id": payload.get("session_id", ""),
        "tool_name": payload.get("tool_name", ""),
        "tool_use_id": payload.get("tool_use_id", payload.get("id", "")),
        "cwd": payload.get("cwd", ""),
        "in_bytes": in_bytes,
        "out_bytes": out_bytes,
        "is_error": is_error,
    }
    if phase == "PostToolUseFailure":
        record["is_interrupt"] = is_interrupt

    if log_path:
        try:
            with open(log_path, "a") as f:
                f.write(json.dumps(record) + "\n")
        except Exception:
            pass  # never let instrumentation break the run

    # Emit no decision; allow the tool call to proceed untouched.
    sys.exit(0)


if __name__ == "__main__":
    main()
