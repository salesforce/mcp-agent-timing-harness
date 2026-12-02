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
"""Tests for the synthetic MCP server and schedule replayer."""

import json
import os
import sys
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
import run_schedule as rs  # noqa: E402

TOL_MS = 150


def batch(n, ms, extra):
    """Build a schedule with one stage of `n` parallel calls of `ms` milliseconds."""
    sched = {"steps": [{"at_ms": 0, "calls": [{"tool": "slow", "args": {"latency_ms": ms}}] * n}]}
    return rs.run(sched, extra)


class T(unittest.TestCase):
    """Timing and behavior tests for the synthetic server."""

    def test_single_latency(self):
        r = batch(1, 300, [])[0]
        self.assertTrue(r["ok"])
        self.assertAlmostEqual(r["latency_ms"], 300, delta=TOL_MS)

    def test_concurrent_batch_overlaps(self):
        r = batch(3, 400, ["--concurrent"])
        for x in r:
            self.assertAlmostEqual(x["latency_ms"], 400, delta=TOL_MS)
        wall = max(x["t_post"] for x in r) - min(x["t_pre"] for x in r)
        self.assertLess(wall, 0.4 + 0.15)

    def test_serial_batch_queues(self):
        r = sorted(batch(3, 300, ["--serial"]), key=lambda x: x["latency_ms"])
        for i, x in enumerate(r):  # ~300, 600, 900
            self.assertAlmostEqual(x["latency_ms"], 300 * (i + 1), delta=TOL_MS * (i + 1))
        wall = max(x["t_post"] for x in r) - min(x["t_pre"] for x in r)
        self.assertAlmostEqual(wall, 0.9, delta=0.25)

    def test_blob_size_and_fail_and_hang(self):
        c = rs.Client([])
        c.request("initialize", {})
        _, _, box, to = c.request("tools/call", {"name": "blob", "arguments": {"bytes": 50000}})
        self.assertFalse(to)
        self.assertEqual(len(box["result"]["content"][0]["text"]), 50000)
        _, _, box, _ = c.request("tools/call", {"name": "fail"})
        self.assertIn("error", box)
        _, _, box, to = c.request("tools/call", {"name": "fail_tool"})
        self.assertTrue(box["result"]["isError"])
        _, _, box, to = c.request("tools/call", {"name": "hang"}, timeout=0.5)
        self.assertTrue(to)
        c.close()

    def test_schedule_file_reproducible(self):
        s = json.load(open(os.path.join(os.path.dirname(HERE), "schedules", "parallel_batch.json")))
        r1 = rs.run(s, ["--serial"])
        r2 = rs.run(s, ["--serial"])
        self.assertEqual([x["tool"] for x in r1], [x["tool"] for x in r2])
        for a, b in zip(r1, r2):
            self.assertAlmostEqual(a["latency_ms"], b["latency_ms"], delta=TOL_MS * 3)


if __name__ == "__main__":
    unittest.main()
