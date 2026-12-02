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
analyze_run.py — turn one run dir into a per-tool latency report + pre-flight
correlation check.

Reads inside <run_dir>:
  tool_timings.jsonl   PRE/POST hook events (per-tool latency, retries, sizes)
  stream.jsonl         full stream-json transcript (turns, tool sequence, guard)
  result.json          the type=="result" envelope (E2E, cost, tokens, turns)
  run_meta.json        shell-measured E2E + exit code

Emits to stdout a human summary and writes:
  tool_latency.csv     one row per tool_name: calls, p50/p95/max ms, errors
  analysis.json        machine-readable rollup

Correlation gate (confirm span correlation on a single smoke run):
  - every POST pairs to a PRE by (session_id, tool_use_id)
  - result.json session_id matches the hook events' session_id
  - unattended guard: zero AskUserQuestion tool uses in the transcript

This module is also imported by compare_runs.py (aggregate_batch, pctl) and
time_decomposition.py (read_jsonl, parse_iso_ts). See the CLI modes at the
bottom of main().

Optional configuration (environment variables; every default is neutral):
  TIMING_STAGE_MAP     path to a JSON file {"stages": {tool_suffix: stage},
                       "substeps": {tool_suffix: label}} that groups tools into
                       named stages for the stage breakdown and step timeline.
                       Without it every tool falls into the "Other" stage.
  TIMING_GOAL_TOOL     tool-name suffix whose successful calls count as the task
                       outcome (unset: no goal check).
  TIMING_GOAL_COUNT    successful goal calls required (default 1).
  TIMING_FINAL_TOOL    tool-name suffix that must succeed at least once for the
                       run to count as having reached its final step (unset: no
                       check).
  TIMING_FAILURE_MARKERS
                       comma-separated phrases; if the final result text
                       contains one (case-insensitive) the task check fails.
"""
import json
import os
import re
import sys
from collections import defaultdict
from datetime import datetime


# ---- stage classification -------------------------------------------------
# A stage map groups tools (by the suffix after the last "__" of
# mcp__<server>__<suffix>) into named workflow stages, so per-tool latency can
# be rolled up into "which stage is slow", not just "which tool". The maps are
# supplied by the user through the file named in $TIMING_STAGE_MAP; by default
# they are empty and every tool lands in the explicit "Other" stage, so
# stage_for() never raises and never silently drops a tool from the rollup.
def _load_stage_maps(path):
    """Return (stages, substeps) dicts read from the JSON file at `path`.

    Missing path, unreadable file or malformed content yields two empty dicts.
    """
    if not path:
        return {}, {}
    try:
        with open(path, encoding="utf-8") as f:
            data = json.load(f)
        stages = {str(k): str(v) for k, v in (data.get("stages") or {}).items()}
        substeps = {str(k): str(v) for k, v in (data.get("substeps") or {}).items()}
        return stages, substeps
    except (OSError, ValueError, AttributeError):
        return {}, {}


TOOL_STAGE_MAP, SUBSTEP_MAP = _load_stage_maps(os.environ.get("TIMING_STAGE_MAP", ""))


def stage_for(tool_name):
    """Map a (possibly mcp__<server>__-prefixed) tool name to its stage.

    The lookup uses TOOL_STAGE_MAP and matches on the suffix after the last
    "__". Anything unmapped (non-MCP tools, or a tool the map does not cover)
    lands in the explicit "Other" bucket, never silently dropped.
    """
    suffix = (tool_name or "").split("__")[-1]
    return TOOL_STAGE_MAP.get(suffix, "Other")


# ---- fine-grained sub-step classification (for the chronological timeline) -
# One level more granular than TOOL_STAGE_MAP. Loaded from the same file
# ("substeps" key); anything unmapped falls back to stage_for().


def substep_for(tool_name):
    """Return a finer-grained label than stage_for() for a tool name.

    Same suffix matching; falls back to the coarse stage label for anything
    SUBSTEP_MAP does not cover.
    """
    suffix = (tool_name or "").split("__")[-1]
    return SUBSTEP_MAP.get(suffix, stage_for(tool_name))


# ---- secret redaction for reasoning excerpts -------------------------------
# analysis.json is meant to be shareable, unlike stream.jsonl, which can carry
# URLs and tokens. Any assistant reasoning text quoted into analysis.json must
# have URL/token-shaped substrings scrubbed first.
_REDACT_PATTERNS = [
    re.compile(r"https?://\S+"),
    re.compile(r"\S*amazonaws\.com\S*"),
    re.compile(r"X-Amz-[A-Za-z0-9_-]*(=\S*)?"),
    re.compile(r"AKIA[0-9A-Z]{16}"),
    re.compile(r"Bearer\s+\S+"),
]


def redact_excerpt(text):
    """Replace any URL/token-shaped substring in text with [REDACTED],
    defensively, BEFORE the text is truncated/stored as a reasoning excerpt."""
    if not text:
        return text
    for pat in _REDACT_PATTERNS:
        text = pat.sub("[REDACTED]", text)
    return text


def read_jsonl(path):
    """Read a JSON-lines file, skipping blank or malformed lines. Missing file gives []."""
    rows = []
    if not os.path.exists(path):
        return rows
    with open(path) as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                rows.append(json.loads(line))
            except Exception:
                pass
    return rows


def pctl(sorted_vals, p):
    """Linear-interpolated percentile `p` (0-100) of an already sorted list; None if empty."""
    if not sorted_vals:
        return None
    if len(sorted_vals) == 1:
        return sorted_vals[0]
    k = (len(sorted_vals) - 1) * (p / 100.0)
    lo = int(k)
    hi = min(lo + 1, len(sorted_vals) - 1)
    frac = k - lo
    return sorted_vals[lo] + (sorted_vals[hi] - sorted_vals[lo]) * frac


# ---- chronological step timeline -------------------------------------------
# stream.jsonl carries an ISO-8601 `timestamp` on every assistant/user message
# (confirmed by direct inspection, cross-checked against tool_timings.jsonl's
# epoch `ts` for the same call to sub-second precision) — enough to build a
# true chronological "Step | Duration" timeline instead of just a whole-run
# bucket sum. See the stage rollup (stage_breakdown) in
# analyze() for the sum; this section builds the ordered episode view.


# Orchestration-only tool calls that would otherwise create a bogus
# micro-episode of their own (they don't represent a pipeline step).
_ORCHESTRATION_TOOLS = {"Skill", "ToolSearch"}


def parse_iso_ts(ts_str):
    """Parse a stream.jsonl `timestamp` (ISO-8601 UTC, "...Z" suffix) into an
    epoch float, timezone-aware (never naive strptime — a naive parse would
    silently shift by the local UTC offset). Returns None if unparseable."""
    if not ts_str:
        return None
    try:
        return datetime.fromisoformat(ts_str.replace("Z", "+00:00")).timestamp()
    except Exception:
        return None


def format_duration_human(seconds):
    """Format a duration in seconds in the example table's own style:
    "~2s" / "~56s" / "~4m 27s". Always "~"-prefixed since these are
    boundary-attributed episode spans, not exact tool latencies."""
    total = max(0, int(round(seconds or 0)))
    if total < 60:
        return f"~{total}s"
    m, s = divmod(total, 60)
    return f"~{m}m {s}s" if s else f"~{m}m"


def extract_tool_events(stream, timings=None):
    """Walk `stream` once, pairing each assistant `tool_use` block with the
    matching user `tool_result` block by tool_use_id, using each message's
    top-level `timestamp` for start/end. `tool_progress` heartbeat entries
    are skipped for free (only `assistant`/`user` types are inspected), as
    is anything with a non-null parent_tool_use_id (a dispatched subagent's
    own tool calls — defensive; none seen in runs inspected so far).

    Falls back to tool_timings.jsonl PRE/POST epoch pairs (`timings`) for any
    tool_use_id whose stream.jsonl timestamps are missing/unparseable, so the
    feature degrades gracefully instead of dropping/crashing on a malformed
    or truncated stream.jsonl.

    Returns events sorted by start_ts, each a dict with tool_use_id,
    tool_name, start_ts, end_ts, is_orchestration. Events with
    no resolvable start_ts from either source are dropped — they cannot be
    placed on a timeline."""
    starts = {}  # tool_use_id -> (tool_name, start_ts)
    ends = {}    # tool_use_id -> end_ts

    for msg in stream:
        if msg.get("parent_tool_use_id") is not None:
            continue
        mtype = msg.get("type")
        if mtype not in ("assistant", "user"):
            continue
        ts = parse_iso_ts(msg.get("timestamp"))
        content = (msg.get("message", {}) or {}).get("content", []) or []
        if not isinstance(content, list):
            continue
        if mtype == "assistant":
            for block in content:
                if not isinstance(block, dict) or block.get("type") != "tool_use":
                    continue
                tu_id = block.get("id")
                if not tu_id:
                    continue
                name = block.get("name", "")
                starts[tu_id] = (name, ts)
        else:  # user
            for block in content:
                if not isinstance(block, dict) or block.get("type") != "tool_result":
                    continue
                tu_id = block.get("tool_use_id")
                if tu_id:
                    ends[tu_id] = ts

    pre_by_id = {}
    post_by_id = {}
    for ev in (timings or []):
        tu_id = ev.get("tool_use_id")
        if not tu_id:
            continue
        if ev.get("phase") == "PreToolUse":
            pre_by_id[tu_id] = ev.get("ts")
        elif ev.get("phase") == "PostToolUse":
            post_by_id[tu_id] = ev.get("ts")

    events = []
    for tu_id, (name, start_ts) in starts.items():
        if start_ts is None:
            start_ts = pre_by_id.get(tu_id)
        if start_ts is None:
            continue
        end_ts = ends.get(tu_id)
        if end_ts is None:
            end_ts = post_by_id.get(tu_id)
        events.append({
            "tool_use_id": tu_id,
            "tool_name": name,
            "start_ts": start_ts,
            "end_ts": end_ts,
            "is_orchestration": name in _ORCHESTRATION_TOOLS,
        })
    events.sort(key=lambda e: e["start_ts"])
    return events


def _find_excerpt_in_span(reasoning_excerpts, start_ts, end_ts):
    """First reasoning excerpt (already redacted/truncated by analyze())
    whose attached timestamp falls inside [start_ts, end_ts)."""
    for ex in reasoning_excerpts or []:
        ts = parse_iso_ts(ex.get("ts"))
        if ts is not None and start_ts <= ts < end_ts:
            return ex.get("excerpt", "")
    return None


def _humanize_excerpt_suffix(text, max_chars=60):
    """Derive a short human-readable suffix from a reasoning excerpt, e.g.
    for a "Rework: Schema — cyclic-relationship reroute" label."""
    text = (text or "").strip()
    if not text:
        return ""
    first = re.split(r"(?<=[.!?])\s", text)[0]
    if len(first) > max_chars:
        first = first[:max_chars].rsplit(" ", 1)[0] + "…"
    return first


def segment_episodes(events, key_fn, run_start_ts, run_end_ts,
                     error_tool_use_ids=None, retries_by_tool=None,
                     reasoning_excerpts=None):
    """Group CONSECUTIVE (chronological-order) events sharing the same
    key_fn(tool_name) label into one episode each — so a non-contiguous
    later recurrence of the same stage/substep automatically becomes a
    separate, later row (rework shows up as its own episode with no special
    detection code needed for that part).

    Key technical decision: each episode's displayed span is [this episode's
    first-call start, NEXT episode's first-call start) — intervening "think
    time" is attributed to the step the agent is about to execute, the way a
    human reading the transcript would. The very first episode starts at
    run_start_ts; the last ends at run_end_ts. This guarantees 100% of E2E
    time is covered with zero unattributed leftover, by construction.

    Returns a list of episode dicts: label, start_ts, end_ts, duration_sec,
    duration_human, pct_of_e2e, calls, tools, is_rework, occurrence_index."""
    error_tool_use_ids = error_tool_use_ids or set()
    retries_by_tool = retries_by_tool or {}
    reasoning_excerpts = reasoning_excerpts or []

    usable = [e for e in events if not e.get("is_orchestration")]
    if not usable:
        return []

    groups = []  # list of (label, [events])
    for e in usable:
        label = key_fn(e["tool_name"])
        if groups and groups[-1][0] == label:
            groups[-1][1].append(e)
        else:
            groups.append((label, [e]))

    boundaries = [run_start_ts] + [g[1][0]["start_ts"] for g in groups[1:]] + [run_end_ts]
    e2e_span = max(run_end_ts - run_start_ts, 1e-9)

    occurrence_counts = defaultdict(int)
    episodes = []
    for i, (label, grp_events) in enumerate(groups):
        occurrence_counts[label] += 1
        occurrence_index = occurrence_counts[label]
        start, end = boundaries[i], boundaries[i + 1]
        duration_sec = max(0.0, end - start)

        has_error = any(e["tool_use_id"] in error_tool_use_ids for e in grp_events)
        has_retry = any(retries_by_tool.get(e["tool_name"], 0) > 0 for e in grp_events)
        is_rework = occurrence_index > 1 or has_error or has_retry

        display_label = label
        matched_excerpt = _find_excerpt_in_span(reasoning_excerpts, start, end)
        if occurrence_index > 1:
            display_label = f"Rework: {label}"
            suffix = _humanize_excerpt_suffix(matched_excerpt)
            if suffix:
                display_label += f" — {suffix}"
        elif is_rework:
            display_label = f"{label} (retry)"

        episodes.append({
            "label": display_label,
            "start_ts": round(start, 3),
            "end_ts": round(end, 3),
            "duration_sec": round(duration_sec, 1),
            "duration_human": format_duration_human(duration_sec),
            "pct_of_e2e": round(duration_sec / e2e_span * 100.0, 1),
            "calls": len(grp_events),
            "tools": sorted({e["tool_name"].split("__")[-1] for e in grp_events}),
            "is_rework": is_rework,
            "occurrence_index": occurrence_index,
        })
    return episodes


def analyze(run_dir):
    """Pure function: pair hook events, compute per-tool latency + PRE-FLIGHT/TASK
    verdicts for one run dir. Returns the analysis dict; writes nothing."""
    timings = read_jsonl(os.path.join(run_dir, "tool_timings.jsonl"))
    stream = read_jsonl(os.path.join(run_dir, "stream.jsonl"))
    result = {}
    rp = os.path.join(run_dir, "result.json")
    if os.path.exists(rp):
        try:
            with open(rp) as f:
                result = json.load(f)
        except Exception:
            result = {}
    meta = {}
    mp = os.path.join(run_dir, "run_meta.json")
    if os.path.exists(mp):
        try:
            with open(mp) as f:
                meta = json.load(f)
        except Exception:
            meta = {}

    # ---- pair PRE/POST hook events into per-call latencies -------------------
    pre = {}
    latencies = defaultdict(list)   # tool_name -> [ms, ...]
    errors = defaultdict(int)
    error_tool_use_ids = set()      # tool_use_id-level error signal, for step_timeline rework detection
    unpaired_post = 0
    failure_events = 0              # PostToolUseFailure events paired to a Pre
    hook_sessions = set()
    # in_bytes/out_bytes per tool (payload measurement).
    # in_bytes comes off the PreToolUse event (the tool_input the agent sent);
    # out_bytes off the paired PostToolUse event (the tool_response body) —
    # both already computed by the hook itself (tool_timing_hook.py:47-55) as
    # len(json.dumps(...)), so this is a pure re-aggregation, no new capture.
    in_bytes_by_tool = defaultdict(list)
    out_bytes_by_tool = defaultdict(list)

    for ev in timings:
        if ev.get("session_id"):
            hook_sessions.add(ev["session_id"])
        key = (ev.get("session_id", ""), ev.get("tool_use_id", ""))
        if ev.get("phase") == "PreToolUse":
            pre[key] = ev
            ib = ev.get("in_bytes")
            if isinstance(ib, (int, float)) and ib >= 0:
                in_bytes_by_tool[ev.get("tool_name", "")].append(ib)
        elif ev.get("phase") in ("PostToolUse", "PostToolUseFailure"):
            p = pre.pop(key, None)
            if p is None:
                unpaired_post += 1
                continue
            if ev.get("phase") == "PostToolUseFailure":
                ev = dict(ev, is_error=True)
                failure_events += 1
            ms = (ev["ts"] - p["ts"]) * 1000.0
            latencies[ev.get("tool_name", "")].append(ms)
            if ev.get("is_error"):
                errors[ev.get("tool_name", "")] += 1
                if ev.get("tool_use_id"):
                    error_tool_use_ids.add(ev["tool_use_id"])
            ob = ev.get("out_bytes")
            if isinstance(ob, (int, float)) and ob >= 0:
                out_bytes_by_tool[ev.get("tool_name", "")].append(ob)

    # Any Pre still in `pre` never got a Post or PostToolUseFailure — a hung
    # call, a killed run, or the failure hook not registered. Surface, don't hide.
    unpaired_pre_events = [
        {"tool_name": e.get("tool_name", ""), "tool_use_id": e.get("tool_use_id", ""), "ts": e.get("ts")}
        for e in pre.values()
    ]
    unpaired_pre = len(unpaired_pre_events)

    # ---- per-tool rollup -----------------------------------------------------
    tool_rows = []
    for tool, vals in latencies.items():
        sv = sorted(vals)
        tool_rows.append({
            "tool_name": tool,
            "calls": len(sv),
            "p50_ms": round(pctl(sv, 50), 1),
            "p95_ms": round(pctl(sv, 95), 1),
            "max_ms": round(max(sv), 1),
            "sum_ms": round(sum(sv), 1),
            "errors": errors.get(tool, 0),
        })
    # rank by total time spent (most-expensive tools)
    tool_rows.sort(key=lambda r: r["sum_ms"], reverse=True)

    # ---- stage rollup ---------------------------------------------------------
    # Pool the per-tool rows above by stage (see TOOL_STAGE_MAP; "Other" when
    # unmapped) so it's possible to say "which STAGE is slow", not just
    # "which tool" — e.g. five different tools each taking 1s individually
    # don't look alarming in the per-tool table, but summed as one stage they
    # might be the single biggest chunk of E2E time.
    e2e_ms_for_pct = None
    if meta.get("shell_e2e_sec"):
        e2e_ms_for_pct = meta["shell_e2e_sec"] * 1000.0
    elif result.get("duration_ms"):
        e2e_ms_for_pct = result["duration_ms"]

    stage_totals_ms = defaultdict(float)
    stage_calls = defaultdict(int)
    stage_tools = defaultdict(set)
    for r in tool_rows:
        stg = stage_for(r["tool_name"])
        stage_totals_ms[stg] += r["sum_ms"]
        stage_calls[stg] += r["calls"]
        stage_tools[stg].add(r["tool_name"].split("__")[-1])

    stage_breakdown = {}
    for stg, total_ms in stage_totals_ms.items():
        pct = round(total_ms / e2e_ms_for_pct * 100.0, 1) if e2e_ms_for_pct else None
        stage_breakdown[stg] = {
            "tools": sorted(stage_tools[stg]),
            "calls": stage_calls[stg],
            "total_ms": round(total_ms, 1),
            "pct_of_e2e": pct,
        }

    # ---- payload (bytes/token-proxy) rollup, per tool then per stage --------
    # Payload prioritization: how many bytes/tokens does each MCP tool's
    # response cost today? token proxy is out_bytes/4 (documented approximation
    # for JSON; see the caveat in the report renderer),
    # not an exact tokenizer count. Purely additive: does not touch latencies/
    # tool_rows/stage_breakdown above, and a run with no PRE/POST byte fields
    # (older tool_timings.jsonl, or a non-MCP tool) just yields empty rows.
    TOKEN_PROXY_DIVISOR = 4
    payload_rows = []
    for tool, out_vals in out_bytes_by_tool.items():
        sv = sorted(out_vals)
        in_vals = in_bytes_by_tool.get(tool, [])
        payload_rows.append({
            "tool_name": tool,
            "calls": len(sv),
            "sum_out_bytes": sum(sv),
            "p50_out_bytes": round(pctl(sv, 50), 1),
            "p95_out_bytes": round(pctl(sv, 95), 1),
            "max_out_bytes": max(sv),
            "sum_in_bytes": sum(in_vals),
            "sum_tokens_proxy": round(sum(sv) / TOKEN_PROXY_DIVISOR, 1),
            "max_tokens_proxy": round(max(sv) / TOKEN_PROXY_DIVISOR, 1),
        })
    payload_rows.sort(key=lambda r: r["sum_out_bytes"], reverse=True)

    payload_by_stage = defaultdict(lambda: {"tools": set(), "calls": 0, "sum_out_bytes": 0, "max_out_bytes": 0})
    for r in payload_rows:
        stg = stage_for(r["tool_name"])
        agg = payload_by_stage[stg]
        agg["tools"].add(r["tool_name"].split("__")[-1])
        agg["calls"] += r["calls"]
        agg["sum_out_bytes"] += r["sum_out_bytes"]
        agg["max_out_bytes"] = max(agg["max_out_bytes"], r["max_out_bytes"])
    payload_by_stage = {
        stg: {
            "tools": sorted(agg["tools"]),
            "calls": agg["calls"],
            "sum_out_bytes": agg["sum_out_bytes"],
            "max_out_bytes": agg["max_out_bytes"],
            "sum_tokens_proxy": round(agg["sum_out_bytes"] / TOKEN_PROXY_DIVISOR, 1),
        }
        for stg, agg in payload_by_stage.items()
    }

    # ---- transcript-derived signals -----------------------------------------
    tool_use_counts = defaultdict(int)
    ask_user_count = 0
    stream_session = ""
    num_turns_stream = 0

    # Reasoning excerpts: buffer assistant `text` blocks in transcript order and
    # flush them (truncated, redacted) as soon as a `tool_use` block follows,
    # attributed to that tool's pipeline stage. A text block with no following
    # tool_use (e.g. the final wrap-up message) is never flushed — there's no
    # stage to attribute it to.
    EXCERPT_MAX_CHARS = 200
    text_buffer = []
    reasoning_excerpts = []

    for msg in stream:
        if msg.get("session_id"):
            stream_session = msg["session_id"]
        if msg.get("type") == "assistant":
            num_turns_stream += 1
            content = (msg.get("message", {}) or {}).get("content", []) or []
            for block in content:
                if not isinstance(block, dict):
                    continue
                btype = block.get("type")
                if btype == "text":
                    txt = block.get("text", "")
                    if txt:
                        text_buffer.append(txt)
                elif btype == "tool_use":
                    name = block.get("name", "")
                    tool_use_counts[name] += 1
                    if name == "AskUserQuestion":
                        ask_user_count += 1
                    if text_buffer:
                        joined = redact_excerpt(" ".join(text_buffer).strip())
                        excerpt = joined[:EXCERPT_MAX_CHARS]
                        if len(joined) > EXCERPT_MAX_CHARS:
                            excerpt += "…"
                        reasoning_excerpts.append({
                            "stage": stage_for(name),
                            "tool": name.split("__")[-1],
                            "excerpt": excerpt,
                            "ts": msg.get("timestamp"),
                        })
                        text_buffer = []

    # retries proxy: tool_use events in transcript vs successful PRE/POST pairs.
    # More tool_use than paired calls for a tool ⇒ retried/failed attempts.
    retries = {}
    for tool, vals in latencies.items():
        seen = tool_use_counts.get(tool, len(vals))
        retries[tool] = max(0, seen - len(vals))

    # ---- chronological step timeline -----------------------------------------
    # Two granularities of the SAME episode segmentation: high-level stages
    # (stage_for) and fine-grained substeps (substep_for). Needs run_meta.json's
    # start_epoch/shell_e2e_sec for its outer boundary; without those there is
    # no wall-clock frame to hang episodes on, so it degrades to empty lists
    # rather than guessing.
    run_start_ts = meta.get("start_epoch")
    run_end_ts = (
        run_start_ts + meta["shell_e2e_sec"]
        if run_start_ts is not None and meta.get("shell_e2e_sec") is not None
        else None
    )
    stage_episodes, substep_episodes = [], []
    if run_start_ts is not None and run_end_ts is not None:
        tool_events = extract_tool_events(stream, timings)
        if tool_events:
            stage_episodes = segment_episodes(
                tool_events, stage_for, run_start_ts, run_end_ts,
                error_tool_use_ids=error_tool_use_ids, retries_by_tool=retries,
                reasoning_excerpts=reasoning_excerpts,
            )
            substep_episodes = segment_episodes(
                tool_events, substep_for, run_start_ts, run_end_ts,
                error_tool_use_ids=error_tool_use_ids, retries_by_tool=retries,
                reasoning_excerpts=reasoning_excerpts,
            )
    step_timeline = {"stages": stage_episodes, "substeps": substep_episodes}

    # ---- TASK COMPLETION (distinct from the plumbing pre-flight) -------------
    # The pre-flight checks only prove the harness instrumentation worked; they
    # say NOTHING about whether the agent reached the outcome the task asked
    # for. A run can end cleanly yet have stopped early, producing timings
    # for only part of the workflow. Such runs must NOT count toward a sample,
    # so surface them here. Everything is configured through the environment
    # (see the module docstring); with nothing configured the only check left
    # is the failure-marker scan.
    #
    # Signals (tool names are matched on the mcp__<server>__<tool> suffix):
    #   - goal_count        : successful calls of TIMING_GOAL_TOOL
    #   - reached_final_step: TIMING_FINAL_TOOL succeeded at least once
    #   - failure_marker    : the final result text contained one of
    #                         TIMING_FAILURE_MARKERS
    def suffix_count(counts, suffix):
        return sum(c for name, c in counts.items() if name.split("__")[-1] == suffix)

    def success_count_by_suffix(suffix):
        # Count DISTINCT successful calls (paired PRE/POST minus is_error ones),
        # not raw tool_use attempts: a failed call's own retry is a separate
        # tool_use entry but must NOT inflate the count.
        total = 0
        for name, vals in latencies.items():
            if name.split("__")[-1] != suffix:
                continue
            total += len(vals) - errors.get(name, 0)
        return total

    goal_tool = os.environ.get("TIMING_GOAL_TOOL", "")
    final_tool = os.environ.get("TIMING_FINAL_TOOL", "")
    try:
        expected_goal_count = int(os.environ.get("TIMING_GOAL_COUNT", "1"))
    except ValueError:
        expected_goal_count = 1
    goal_attempts = suffix_count(tool_use_counts, goal_tool) if goal_tool else None
    goal_count = success_count_by_suffix(goal_tool) if goal_tool else None
    reached_final_step = success_count_by_suffix(final_tool) > 0 if final_tool else True

    result_text = (result.get("result") or "") if isinstance(result.get("result"), str) else ""
    failure_markers = [m.strip().lower() for m in os.environ.get("TIMING_FAILURE_MARKERS", "").split(",") if m.strip()]
    failure_marker = any(m in result_text.lower() for m in failure_markers)

    task_checks = {
        "no_failure_marker": not failure_marker,
        "reached_final_step": reached_final_step,
        "goal_count_met": goal_count is None or goal_count >= expected_goal_count,
    }
    task_complete = all(task_checks.values())

    # ---- correlation / unattended gate --------------------------------------
    result_session = result.get("session_id", "")
    sessions = set(x for x in [result_session, stream_session] if x) | hook_sessions
    session_consistent = len(sessions) <= 1 and len(sessions) >= 0

    checks = {
        "hook_events_captured": len(timings) > 0,
        "post_all_paired": unpaired_post == 0,
        "pre_all_paired": unpaired_pre == 0,
        "session_ids_consistent": session_consistent,
        "unattended_no_askuser": ask_user_count == 0,
        "result_envelope_present": bool(result),
    }
    passed = all(checks.values())

    # ---- time-to-first-tool-call  --------------------------------
    # Proxy for "time until the agent starts doing anything", not the tool
    # hook's own PreToolUse ts, but still not exactly a client-arrival TTFT.
    # stream.jsonl DOES carry a per-event wallclock (`timestamp` on every
    # assistant/user message — see extract_tool_events() above, which uses
    # it to build step_timeline); this metric intentionally stays anchored to
    # the PreToolUse hook ts instead, to stay comparable with older run data.
    # Null if either side is missing (older run_meta.json without
    # start_epoch, or a run with zero PreToolUse events).
    start_epoch = meta.get("start_epoch")
    pre_ts_vals = [ev["ts"] for ev in timings if ev.get("phase") == "PreToolUse" and "ts" in ev]
    time_to_first_tool_ms = None
    if start_epoch is not None and pre_ts_vals:
        time_to_first_tool_ms = round((min(pre_ts_vals) - start_epoch) * 1000.0, 1)

    # ---- derived token/cost metrics  ------------------------------------
    usage = result.get("usage", {}) or {}
    output_tokens = usage.get("output_tokens")
    num_turns_result = result.get("num_turns")
    output_tokens_per_turn = None
    if output_tokens is not None and num_turns_result:
        output_tokens_per_turn = round(output_tokens / num_turns_result, 1)

    total_cost_usd = result.get("total_cost_usd")
    cost_per_goal_call = None
    if total_cost_usd is not None and goal_count:
        cost_per_goal_call = round(total_cost_usd / goal_count, 4)

    return {
        "run_dir": run_dir,
        "case": meta.get("case", ""),
        "model": meta.get("model", ""),
        "client": meta.get("client", "claude-code"),
        "mcp_server": meta.get("mcp_server", ""),
        "claude_rc": meta.get("claude_rc"),
        "shell_e2e_sec": meta.get("shell_e2e_sec"),
        "result_duration_ms": result.get("duration_ms"),
        "result_duration_api_ms": result.get("duration_api_ms"),
        "num_turns_result": result.get("num_turns"),
        "num_turns_stream": num_turns_stream,
        "total_cost_usd": total_cost_usd,
        "usage": usage,
        "output_tokens_per_turn": output_tokens_per_turn,
        "cost_per_goal_call": cost_per_goal_call,
        "time_to_first_tool_ms": time_to_first_tool_ms,
        "sessions_seen": sorted(sessions),
        "unpaired_post_events": unpaired_post,
        "unpaired_pre_events": unpaired_pre,
        "unpaired_pre_detail": unpaired_pre_events,
        "failure_events": failure_events,
        "askuser_count": ask_user_count,
        "tool_latency_ranked": tool_rows,
        "raw_latencies_ms": {tool: sorted(vals) for tool, vals in latencies.items()},
        "retries_by_tool": retries,
        "preflight_checks": checks,
        "preflight_pass": passed,
        "task_checks": task_checks,
        "task_complete": task_complete,
        "task_signals": {
            "reached_final_step": reached_final_step,
            "goal_count": goal_count,
            "goal_attempts": goal_attempts,
            "expected_goal_count": expected_goal_count if goal_tool else None,
            "failure_marker": failure_marker,
        },
        "stage_breakdown": stage_breakdown,
        "reasoning_excerpts": reasoning_excerpts,
        "payload_by_tool": payload_rows,
        "payload_by_stage": payload_by_stage,
        "step_timeline": step_timeline,
    }


def write_artifacts(run_dir, analysis):
    """Write analysis.json, tool_latency.csv and payload_by_tool.csv into the run directory."""
    with open(os.path.join(run_dir, "analysis.json"), "w") as f:
        json.dump(analysis, f, indent=2)

    with open(os.path.join(run_dir, "tool_latency.csv"), "w") as f:
        f.write("tool_name,calls,p50_ms,p95_ms,max_ms,sum_ms,errors,retries\n")
        for r in analysis["tool_latency_ranked"]:
            f.write("{tool_name},{calls},{p50_ms},{p95_ms},{max_ms},{sum_ms},{errors},{ret}\n".format(
                ret=analysis["retries_by_tool"].get(r["tool_name"], 0), **r))

    with open(os.path.join(run_dir, "payload_by_tool.csv"), "w") as f:
        f.write("tool_name,calls,sum_out_bytes,p50_out_bytes,p95_out_bytes,max_out_bytes,"
                "sum_in_bytes,sum_tokens_proxy,max_tokens_proxy\n")
        for r in analysis.get("payload_by_tool", []):
            f.write("{tool_name},{calls},{sum_out_bytes},{p50_out_bytes},{p95_out_bytes},"
                    "{max_out_bytes},{sum_in_bytes},{sum_tokens_proxy},{max_tokens_proxy}\n".format(**r))


def print_summary(analysis):
    """Print the human-readable summary of an analysis result."""
    tool_rows = analysis["tool_latency_ranked"]
    retries = analysis["retries_by_tool"]
    checks = analysis["preflight_checks"]
    task_checks = analysis["task_checks"]

    print("\n================ RUN ANALYSIS ================")
    print(f"case={analysis['case']}  model={analysis['model']}  rc={analysis['claude_rc']}")
    e2e = analysis["shell_e2e_sec"]
    dur = analysis["result_duration_ms"]
    print(f"E2E: shell={e2e}s" + (f"  |  result.duration_ms={dur} ({round(dur / 1000, 1)}s)" if dur else ""))
    ttft = analysis.get("time_to_first_tool_ms")
    if ttft is not None:
        print(f"time_to_first_tool_ms={ttft} (proxy for TTFT, not true stream TTFT)")
    print(f"turns: result={analysis['num_turns_result']}  stream={analysis['num_turns_stream']}"
          f"   cost_usd={analysis['total_cost_usd']}")
    usage = analysis.get("usage") or {}
    if usage:
        print(f"tokens: input={usage.get('input_tokens')}  output={usage.get('output_tokens')}"
              f"  cache_read={usage.get('cache_read_input_tokens')}"
              f"  cache_creation={usage.get('cache_creation_input_tokens')}")
    if analysis.get("output_tokens_per_turn") is not None:
        print(f"  output_tokens_per_turn={analysis['output_tokens_per_turn']}")
    if analysis.get("cost_per_goal_call") is not None:
        print(f"  cost_per_goal_call=${analysis['cost_per_goal_call']}")
    if tool_rows:
        print("\nMost-expensive tools (by total ms):")
        print(f"  {'tool':32} {'calls':>5} {'p50':>8} {'p95':>8} {'sum_ms':>10} {'err':>4} {'retry':>6}")
        for r in tool_rows[:12]:
            short = r["tool_name"].split('__')[-1]
            print(f"  {short:32} {r['calls']:>5} {r['p50_ms']:>8} {r['p95_ms']:>8} "
                  f"{r['sum_ms']:>10} {r['errors']:>4} {retries.get(r['tool_name'], 0):>6}")
    else:
        print("\nNo paired tool-call timings captured "
              "(hook may not have fired — check matcher / MCP server name).")

    print("\nPre-flight checks (harness plumbing):")
    for k, v in checks.items():
        print(f"  [{'PASS' if v else 'FAIL'}] {k}")
    passed = analysis["preflight_pass"]
    print(f"PRE-FLIGHT: {'✅ PASS — instrumentation OK' if passed else '❌ FAIL — fix before real runs'}")

    print("\nTask completion (did the agent reach the configured outcome?):")
    for k, v in task_checks.items():
        print(f"  [{'PASS' if v else 'FAIL'}] {k}")
    sig = analysis["task_signals"]
    if sig.get("goal_count") is not None:
        print(f"  (goal tool {sig['goal_count']}/{sig['expected_goal_count']} succeeded, "
              f"{sig['goal_attempts']} attempts total)")
    if analysis["task_complete"]:
        print("TASK: ✅ COMPLETE — countable toward the perf sample")
    else:
        print("TASK: ❌ INCOMPLETE — DO NOT count toward N; perf numbers are partial")
    print("==============================================\n")


def render_payload_section(payload_by_tool, heading="## Payload / token-proxy by tool"):
    """Render analyze()'s payload_by_tool rows (bytes/token-proxy)
    as a markdown table, ranked by sum_out_bytes.
    token proxy = out_bytes/4 (documented JSON approximation, not an exact
    tokenizer count). Returns [] if empty (older
    tool_timings.jsonl with no byte fields, or zero MCP tool calls)."""
    lines = []
    payload_by_tool = payload_by_tool or []
    if not payload_by_tool:
        return lines
    lines.append(heading)
    lines.append("")
    lines.append("| tool | calls | sum out bytes | p50 out bytes | max out bytes | sum tokens (proxy) |")
    lines.append("|---|---:|---:|---:|---:|---:|")
    for r in payload_by_tool:
        short = r["tool_name"].split("__")[-1]
        lines.append(
            f"| {short} | {r['calls']} | {r['sum_out_bytes']} | {r['p50_out_bytes']} | "
            f"{r['max_out_bytes']} | {r['sum_tokens_proxy']} |"
        )
    lines.append("")
    lines.append(
        "_Token proxy = out_bytes / 4 (JSON approximation, not an exact tokenizer count)._"
    )
    lines.append("")
    return lines


def render_stage_breakdown_section(stage_breakdown, heading="## Stage breakdown"):
    """Render a stage_breakdown dict (as produced by analyze()'s stage rollup
    or aggregate_batch()'s pooled "stages" key) as a markdown table section.
    Returns [] (no section at all) if stage_breakdown is empty."""
    lines = []
    stage_breakdown = stage_breakdown or {}
    if not stage_breakdown:
        return lines
    lines.append(heading)
    lines.append("")
    lines.append("| stage | tools | calls | total ms | % of E2E |")
    lines.append("|---|---|---:|---:|---:|")
    for stg, row in sorted(
        stage_breakdown.items(), key=lambda kv: kv[1]["total_ms"], reverse=True
    ):
        pct = f"{row['pct_of_e2e']}%" if row.get("pct_of_e2e") is not None else "—"
        lines.append(
            f"| {stg} | {', '.join(row['tools'])} | {row['calls']} | {row['total_ms']} | {pct} |"
        )
    lines.append("")
    return lines


def render_step_timeline_section(step_timeline, heading="## Step timeline"):
    """Render step_timeline (as produced by analyze()'s two segment_episodes()
    passes) as two chronological markdown tables — high-level stages, then
    fine-grained substeps — each ending in a **Total** footer row, mirroring
    a conventional step/duration table. Returns [] if step_timeline has no
    episodes at all (e.g. an older run_meta.json without start_epoch)."""
    lines = []
    step_timeline = step_timeline or {}
    stages = step_timeline.get("stages") or []
    substeps = step_timeline.get("substeps") or []
    if not stages and not substeps:
        return lines

    def render_table(episodes, sub_heading):
        rows = [f"### {sub_heading}", ""]
        rows.append("| step | duration | % of E2E | rework |")
        rows.append("|---|---:|---:|---|")
        total_sec = 0.0
        for ep in episodes:
            total_sec += ep["duration_sec"]
            rework = "⚠️ rework" if ep.get("is_rework") else ""
            pct = f"{ep['pct_of_e2e']}%" if ep.get("pct_of_e2e") is not None else "—"
            rows.append(f"| {ep['label']} | {ep['duration_human']} | {pct} | {rework} |")
        rows.append(f"| **Total** | **{format_duration_human(total_sec)}** | **100%** | |")
        rows.append("")
        return rows

    lines.append(heading)
    lines.append("")
    if stages:
        lines.extend(render_table(stages, "High-level stages"))
    if substeps:
        lines.extend(render_table(substeps, "Fine-grained substeps"))
    return lines


def render_reasoning_notes_section(reasoning_excerpts, heading="## Reasoning notes", note=None):
    """Render a reasoning_excerpts list (as produced by analyze()) as a
    markdown section, grouped by stage and capped at 2 excerpts per stage.
    `note` overrides the default "where to find the rest" caption. Returns []
    if reasoning_excerpts is empty."""
    lines = []
    reasoning_excerpts = reasoning_excerpts or []
    if not reasoning_excerpts:
        return lines
    lines.append(heading)
    lines.append("")
    lines.append(
        note
        if note is not None
        else (
            "Assistant reasoning excerpts (truncated, secret-redacted), capped at 2 per "
            "stage here — the full list is in analysis.json's `reasoning_excerpts`."
        )
    )
    lines.append("")
    by_stage = defaultdict(list)
    for ex in reasoning_excerpts:
        by_stage[ex["stage"]].append(ex)
    for stg in sorted(by_stage):
        lines.append(f"**{stg}**")
        for ex in by_stage[stg][:2]:
            lines.append(f"- ({ex['tool']}) {ex['excerpt']}")
    lines.append("")
    return lines


def render_report_markdown(analysis):
    """Render one run's analysis dict as a markdown REPORT.md body."""
    lines = []
    lines.append(f"# Run report — {analysis['case']} / {analysis['model']}")
    lines.append("")
    lines.append(f"- Client: {analysis.get('client', 'claude-code')}")
    lines.append(f"- MCP server: `{analysis['mcp_server']}`")
    lines.append(f"- Shell E2E: {analysis['shell_e2e_sec']}s")
    if analysis.get("result_duration_ms"):
        lines.append(f"- Result duration: {round(analysis['result_duration_ms']/1000, 1)}s")
    if analysis.get("time_to_first_tool_ms") is not None:
        lines.append(
            f"- Time to first tool call: {round(analysis['time_to_first_tool_ms']/1000, 1)}s "
            "(proxy for TTFT, not true stream TTFT)"
        )
    lines.append(f"- Cost: ${analysis['total_cost_usd']}")
    if analysis.get("cost_per_goal_call") is not None:
        lines.append(f"- Cost per successful goal call: ${analysis['cost_per_goal_call']}")
    lines.append(f"- Turns: {analysis['num_turns_result']}")
    usage = analysis.get("usage") or {}
    if usage:
        lines.append(
            f"- Tokens: input={usage.get('input_tokens')}, output={usage.get('output_tokens')}, "
            f"cache_read={usage.get('cache_read_input_tokens')}, "
            f"cache_creation={usage.get('cache_creation_input_tokens')}"
        )
    if analysis.get("output_tokens_per_turn") is not None:
        lines.append(f"- Output tokens per turn: {analysis['output_tokens_per_turn']}")
    lines.append("")

    passed = analysis["preflight_pass"]
    lines.append(f"## PRE-FLIGHT: {'✅ PASS' if passed else '❌ FAIL'}")
    for k, v in analysis["preflight_checks"].items():
        lines.append(f"- [{'x' if v else ' '}] {k}")
    lines.append("")

    task_complete = analysis["task_complete"]
    lines.append(f"## TASK: {'✅ COMPLETE' if task_complete else '❌ INCOMPLETE'}")
    for k, v in analysis["task_checks"].items():
        lines.append(f"- [{'x' if v else ' '}] {k}")
    sig = analysis["task_signals"]
    if sig.get("goal_count") is not None:
        lines.append(f"- goal tool {sig['goal_count']}/{sig['expected_goal_count']} succeeded "
                     f"({sig['goal_attempts']} attempts)")
    lines.append("")

    tool_rows = analysis["tool_latency_ranked"]
    if tool_rows:
        lines.append("## Per-tool latency (ranked by total time)")
        lines.append("")
        lines.append("| tool | calls | p50 ms | p95 ms | max ms | sum ms | errors | retries |")
        lines.append("|---|---:|---:|---:|---:|---:|---:|---:|")
        retries = analysis["retries_by_tool"]
        for r in tool_rows:
            short = r["tool_name"].split("__")[-1]
            lines.append(
                f"| {short} | {r['calls']} | {r['p50_ms']} | {r['p95_ms']} | {r['max_ms']} | "
                f"{r['sum_ms']} | {r['errors']} | {retries.get(r['tool_name'], 0)} |"
            )
        lines.append("")

    lines.extend(render_stage_breakdown_section(analysis.get("stage_breakdown")))
    lines.extend(render_payload_section(analysis.get("payload_by_tool")))
    lines.extend(render_step_timeline_section(analysis.get("step_timeline")))
    lines.extend(render_reasoning_notes_section(analysis.get("reasoning_excerpts")))

    lines.extend(render_timing_caveat_section())

    return "\n".join(lines)


def render_timing_caveat_section():
    """Return the standing caveat lines appended to every rendered report."""
    return [
        "## Timing caveat",
        "",
        "Per-tool latency above is client-observed (includes local network RTT) "
        "and has no model-time-versus-tool-execution split from the tool hook "
        "alone; use time_decomposition.py for that attribution.",
        "",
    ]


def aggregate_batch(analyses):
    """Collapse a list of per-iteration analysis dicts into a per-tool p50/p95
    aggregate over iterations that are BOTH TASK-passing and PRE-FLIGHT-passing
    ("counts toward a sample only if both are green"). Shared with
    compare_runs.py's batch-vs-batch comparison so neither re-implements
    PRE/POST pairing or per-tool rollup.

    Percentiles are computed by POOLING each passing iteration's raw per-call
    latencies (analysis["raw_latencies_ms"]) into one flat list per tool, then
    taking pctl() over that pooled list. This matters for tools called once
    per run: with only one sample per run, a per-run p50 and p95 are trivially
    identical (see pctl()'s single-element branch), and taking the median of
    those identical per-run percentiles just reproduces the same degenerate
    number at the batch level — hiding real cross-run variance. Pooling first
    fixes that. Falls back to the old median-of-per-run-percentiles method for
    any analysis dict that predates the raw_latencies_ms field.

    Returns {"n_total":.., "n_task_pass":.., "tools": {tool: {"p50_ms":..,
    "p95_ms":.., "calls":sum}}, "task_complete": bool (any passing iterations?)}."""
    passing = [a for a in analyses if a.get("task_complete") and a.get("preflight_pass")]

    per_tool_pooled = defaultdict(list)
    per_tool_p50_fallback = defaultdict(list)
    per_tool_p95_fallback = defaultdict(list)
    per_tool_calls = defaultdict(int)
    has_raw = all("raw_latencies_ms" in a for a in passing) if passing else False

    for a in passing:
        for row in a.get("tool_latency_ranked", []):
            per_tool_calls[row["tool_name"]] += row["calls"]
            per_tool_p50_fallback[row["tool_name"]].append(row["p50_ms"])
            per_tool_p95_fallback[row["tool_name"]].append(row["p95_ms"])
        for tool, vals in a.get("raw_latencies_ms", {}).items():
            per_tool_pooled[tool].extend(vals)

    def median(vals):
        return pctl(sorted(vals), 50)

    tools = {}
    if has_raw:
        for tool, vals in per_tool_pooled.items():
            sv = sorted(vals)
            tools[tool] = {
                "p50_ms": round(pctl(sv, 50), 1),
                "p95_ms": round(pctl(sv, 95), 1),
                "calls": per_tool_calls[tool],
            }
    else:
        for tool in per_tool_p50_fallback:
            tools[tool] = {
                "p50_ms": round(median(per_tool_p50_fallback[tool]), 1),
                "p95_ms": round(median(per_tool_p95_fallback[tool]), 1),
                "calls": per_tool_calls[tool],
            }

    # Pool stage_breakdown totals across passing iterations too. Purely
    # additive: this key is new (compare_runs.py only reads .get("tools") /
    # .get("n_task_pass") / .get("n_total") off this dict — see module
    # docstring above — so adding "stages" alongside "tools" cannot disturb
    # it). total_ms/calls are summed; pct_of_e2e is re-derived as an average
    # of each iteration's own pct_of_e2e for that stage (each iteration's E2E
    # differs, so summing raw ms and dividing by one E2E wouldn't be
    # meaningful the way it is per-run).
    stage_totals_ms = defaultdict(float)
    stage_calls = defaultdict(int)
    stage_tools = defaultdict(set)
    stage_pct_samples = defaultdict(list)
    for a in passing:
        for stg, row in a.get("stage_breakdown", {}).items():
            stage_totals_ms[stg] += row.get("total_ms", 0) or 0
            stage_calls[stg] += row.get("calls", 0) or 0
            stage_tools[stg].update(row.get("tools", []))
            if row.get("pct_of_e2e") is not None:
                stage_pct_samples[stg].append(row["pct_of_e2e"])

    stages = {}
    for stg in stage_totals_ms:
        pct_samples = stage_pct_samples.get(stg)
        stages[stg] = {
            "tools": sorted(stage_tools[stg]),
            "calls": stage_calls[stg],
            "total_ms": round(stage_totals_ms[stg], 1),
            "pct_of_e2e": round(sum(pct_samples) / len(pct_samples), 1) if pct_samples else None,
        }

    return {
        "n_total": len(analyses),
        "n_task_pass": len(passing),
        "tools": tools,
        "stages": stages,
        "task_complete": len(passing) > 0,
    }


def main():
    """Command-line entry point."""
    if len(sys.argv) < 2:
        print("usage: analyze_run.py <run_dir>\n"
              "       analyze_run.py --report <analysis.json>", file=sys.stderr)
        sys.exit(2)

    if sys.argv[1] == "--report":
        if len(sys.argv) < 3:
            print("usage: analyze_run.py --report <analysis.json>", file=sys.stderr)
            sys.exit(2)
        with open(sys.argv[2]) as f:
            analysis = json.load(f)
        print(render_report_markdown(analysis))
        sys.exit(0)

    run_dir = sys.argv[1]
    analysis = analyze(run_dir)
    write_artifacts(run_dir, analysis)
    print_summary(analysis)

    # Exit non-zero if EITHER the plumbing failed OR the task didn't complete, so
    # a batch driver (`&& next`) stops on a bad run instead of banking junk data.
    sys.exit(0 if (analysis["preflight_pass"] and analysis["task_complete"]) else 1)


if __name__ == "__main__":
    main()
