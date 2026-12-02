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
"""Tests for the configurable parts: stage map, task checks, hook, manifest and comparison guard."""

import contextlib
import importlib
import json
import os
import subprocess
import sys
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
HARNESS = os.path.join(ROOT, "harness")
sys.path.insert(0, HARNESS)

import manifest  # noqa: E402

TRACE = os.path.join(ROOT, "example-traces", "concurrent")


@contextlib.contextmanager
def configured(env):
    """Yield a fresh analyze_run module imported with `env` applied to os.environ.

    The environment stays applied inside the with-block because the task checks read it
    when analyze() runs; the stage map is read at import time.
    """
    saved = {k: os.environ.get(k) for k in env}
    os.environ.update(env)
    try:
        sys.modules.pop("analyze_run", None)
        yield importlib.import_module("analyze_run")
    finally:
        for k, v in saved.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v
        sys.modules.pop("analyze_run", None)


class TestAnalyzeConfig(unittest.TestCase):
    """The stage map and task checks are opt-in and neutral by default."""

    def test_defaults_are_neutral(self):
        with configured({"TIMING_STAGE_MAP": "", "TIMING_GOAL_TOOL": "", "TIMING_FINAL_TOOL": ""}) as mod:
            self.assertEqual(mod.stage_for("mcp__fake__echo"), "Other")
            a = mod.analyze(TRACE)
        self.assertTrue(a["task_complete"])
        self.assertIsNone(a["task_signals"]["goal_count"])

    def test_stage_map_file(self):
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "stages.json")
            with open(path, "w") as f:
                json.dump({"stages": {"echo": "Warmup"}, "substeps": {"echo": "Echo call"}}, f)
            with configured({"TIMING_STAGE_MAP": path}) as mod:
                self.assertEqual(mod.stage_for("mcp__fake__echo"), "Warmup")
                self.assertEqual(mod.substep_for("mcp__fake__echo"), "Echo call")
                self.assertEqual(mod.stage_for("mcp__fake__slow"), "Other")

    def test_bad_stage_map_falls_back_to_empty(self):
        with configured({"TIMING_STAGE_MAP": "/nonexistent/stages.json"}) as mod:
            self.assertEqual(mod.stage_for("mcp__fake__echo"), "Other")

    def test_goal_tool_gates_task_completion(self):
        with configured({"TIMING_GOAL_TOOL": "slow", "TIMING_GOAL_COUNT": "4"}) as mod:
            self.assertTrue(mod.analyze(TRACE)["task_complete"])
        with configured({"TIMING_GOAL_TOOL": "slow", "TIMING_GOAL_COUNT": "5"}) as mod:
            a = mod.analyze(TRACE)
        self.assertFalse(a["task_complete"])
        self.assertFalse(a["task_checks"]["goal_count_met"])

    def test_missing_final_tool_fails_task(self):
        with configured({"TIMING_FINAL_TOOL": "no_such_tool"}) as mod:
            a = mod.analyze(TRACE)
        self.assertFalse(a["task_checks"]["reached_final_step"])

    def test_failure_marker_fails_task(self):
        with tempfile.TemporaryDirectory() as d:
            for name in ("tool_timings.jsonl", "stream.jsonl", "run_meta.json"):
                with open(os.path.join(TRACE, name)) as src, open(os.path.join(d, name), "w") as dst:
                    dst.write(src.read())
            with open(os.path.join(d, "result.json"), "w") as f:
                json.dump({"result": "Run aborted: STOPPING NOW", "session_id": "synthetic-session"}, f)
            with configured({"TIMING_FAILURE_MARKERS": "stopping now, other"}) as mod:
                a = mod.analyze(d)
        self.assertTrue(a["task_signals"]["failure_marker"])
        self.assertFalse(a["task_complete"])


class TestHook(unittest.TestCase):
    """The hook appends one JSON line per event and never fails the caller."""

    def run_hook(self, payload, phase):
        """Invoke the hook script with a JSON payload and return its completed process."""
        with tempfile.TemporaryDirectory() as d:
            log = os.path.join(d, "t.jsonl")
            env = dict(os.environ, TIMING_LOG=log, HOOK_PHASE=phase)
            p = subprocess.run([sys.executable, os.path.join(HARNESS, "hooks", "tool_timing_hook.py")],
                               input=payload, text=True, env=env, capture_output=True)
            self.assertEqual(p.returncode, 0)
            self.assertEqual(p.stdout, "")
            with open(log) as f:
                return [json.loads(line) for line in f]

    def test_pre_and_post_records(self):
        pre = self.run_hook(json.dumps({"session_id": "s", "tool_name": "mcp__fake__echo", "tool_use_id": "t1",
                                        "tool_input": {"a": 1}}), "PreToolUse")[0]
        self.assertEqual((pre["phase"], pre["tool_use_id"]), ("PreToolUse", "t1"))
        self.assertGreater(pre["in_bytes"], 0)
        post = self.run_hook(json.dumps({"session_id": "s", "tool_name": "mcp__fake__echo", "tool_use_id": "t1",
                                         "tool_response": {"isError": True}}), "PostToolUse")[0]
        self.assertTrue(post["is_error"])

    def test_failure_event_is_an_error(self):
        rec = self.run_hook(json.dumps({"tool_use_id": "t2", "error": "boom"}), "PostToolUseFailure")[0]
        self.assertTrue(rec["is_error"])
        self.assertEqual(rec["out_bytes"], 4)

    def test_garbage_input_is_swallowed(self):
        rec = self.run_hook("not json", "PreToolUse")[0]
        self.assertEqual(rec["tool_name"], "")


class TestManifest(unittest.TestCase):
    """Manifest hashing and the pinned-environment check."""

    def test_write_and_check_roundtrip(self):
        with tempfile.TemporaryDirectory() as d:
            with open(os.path.join(d, "stream.jsonl"), "w") as f:
                f.write(json.dumps({"type": "system", "subtype": "init", "model": "m1",
                                    "tools": ["a", "b"], "mcp_servers": [{"name": "fake"}]}) + "\n")
            wrapper = os.path.join(d, "wrapper.sh")
            with open(wrapper, "w") as f:
                f.write("#!/bin/sh\n")
            self.assertEqual(manifest.main(["write", d, "--wrapper", wrapper]), 0)
            with open(os.path.join(d, "run_manifest.json")) as f:
                m = json.load(f)
            self.assertEqual((m["model_id"], m["tool_count"], m["mcp_servers"]), ("m1", 2, ["fake"]))
            self.assertEqual(len(m["wrapper_sha"]), 64)
            pinned = os.path.join(d, "pinned.json")
            with open(pinned, "w") as f:
                json.dump({"model_id": "m1"}, f)
            self.assertEqual(manifest.main(["--check", d, "--expected", pinned]), 0)
            with open(pinned, "w") as f:
                json.dump({"model_id": "other"}, f)
            self.assertEqual(manifest.main(["--check", d, "--expected", pinned]), 1)


class TestCompareGuard(unittest.TestCase):
    """compare_runs refuses to compare runs whose environments differ."""

    def make_run(self, root, name, model):
        """Create a minimal run directory whose manifest records `model`."""
        d = os.path.join(root, name)
        os.makedirs(d)
        with open(os.path.join(d, "analysis.json"), "w") as f:
            json.dump({"case": name, "task_complete": True,
                       "tool_latency_ranked": [{"tool_name": "mcp__fake__echo", "p50_ms": 100, "p95_ms": 100,
                                                "calls": 1}]}, f)
        with open(os.path.join(d, "run_manifest.json"), "w") as f:
            json.dump({"model_id": model, "tool_count": 2}, f)
        return d

    def run_compare(self, a, b, out):
        """Run compare_runs.py on two run directories and return the completed process."""
        env = dict(os.environ, COMPARE_OUTPUT_DIR=out)
        return subprocess.run([sys.executable, os.path.join(HARNESS, "compare_runs.py"), a, b],
                              env=env, capture_output=True, text=True)

    def test_mismatched_model_is_refused(self):
        with tempfile.TemporaryDirectory() as d:
            a, b = self.make_run(d, "a", "m1"), self.make_run(d, "b", "m2")
            p = self.run_compare(a, b, os.path.join(d, "out"))
            self.assertEqual(p.returncode, 1)
            self.assertIn("REFUSED", p.stderr)

    def test_matching_environment_compares(self):
        with tempfile.TemporaryDirectory() as d:
            a, b = self.make_run(d, "a", "m1"), self.make_run(d, "b", "m1")
            p = self.run_compare(a, b, os.path.join(d, "out"))
            self.assertEqual(p.returncode, 0, p.stderr)


class TestRedactionScan(unittest.TestCase):
    """The scanner flags secrets and user-supplied deny patterns, and masks what it reports."""

    def scan(self, text, *extra):
        """Scan a one-file temporary tree holding `text`; return (exit code, stdout)."""
        with tempfile.TemporaryDirectory() as d:
            with open(os.path.join(d, "f.txt"), "w") as f:
                f.write(text)
            p = subprocess.run([sys.executable, "-I", os.path.join(ROOT, "redaction_scan.py"), *extra, d],
                               capture_output=True, text=True)
            return p.returncode, p.stdout

    def test_clean_text_passes(self):
        """Ordinary text produces no findings."""
        self.assertEqual(self.scan("nothing to see here\n")[0], 0)

    def test_bearer_token_flagged_and_masked(self):
        """A bearer token is reported with a masked match, never in full."""
        code, out = self.scan("Authorization: " + "Bear" + "er abcdefghijklmnopqrstuvwxyz0123\n")
        self.assertEqual(code, 1)
        self.assertIn("[bearer_token]", out)
        self.assertNotIn("abcdefghijklmnop", out)

    def test_deny_pattern(self):
        """A site-specific term is flagged only when passed as --deny-pattern."""
        self.assertEqual(self.scan("codename-x\n")[0], 0)
        self.assertEqual(self.scan("codename-x\n", "--deny-pattern", "codename-[a-z]")[0], 1)


if __name__ == "__main__":
    unittest.main()
