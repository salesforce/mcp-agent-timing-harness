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
"""Unit tests: example-trace generation, decomposition invariants, simulation and reproduce script."""

import io
import contextlib
import os
import random
import subprocess
import sys
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)  # repository root
ART = ROOT
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "sim"))
sys.path.insert(0, os.path.join(ROOT, "harness"))

import make_example_traces as met  # noqa: E402
import regression_sim as sim  # noqa: E402
from time_decomposition import decompose  # noqa: E402

TRACES = os.path.join(ART, "example-traces")


def tree(root):
    """Return a {relative_path: content} map of a directory tree, for comparisons."""
    out = {}
    for dp, _, fs in os.walk(root):
        for f in fs:
            p = os.path.join(dp, f)
            with open(p, "rb") as fh:
                out[os.path.relpath(p, root)] = fh.read()
    return out


class TestGenerator(unittest.TestCase):
    """The example-trace generator is deterministic and matches the committed traces."""

    def test_deterministic_and_matches_committed(self):
        with tempfile.TemporaryDirectory() as a, tempfile.TemporaryDirectory() as b:
            for d in (a, b):
                with contextlib.redirect_stdout(io.StringIO()):
                    met.main(["--out", d])
            self.assertEqual(tree(a), tree(b))
            self.assertEqual(tree(a), tree(TRACES))

    def test_virtual_server_serial_vs_concurrent(self):
        for serial, ends in ((True, [0.4, 0.8, 1.2]), (False, [0.4, 0.4, 0.4])):
            s = met.VirtualServer(serial)
            got = [round(s.call("slow", {"latency_ms": 400}, 0.0)["end"], 6) for _ in range(3)]
            self.assertEqual(got, ends)

    def test_hang_has_no_end(self):
        self.assertIsNone(met.VirtualServer(False).call("hang", {}, 0.0)["end"])


class TestDecomposition(unittest.TestCase):
    """Bucket decomposition invariants on the example traces."""

    def run_of(self, name):
        """Return the decomposition result for the named example run."""
        r = decompose(os.path.join(TRACES, name))
        self.assertEqual(r["status"], "ok", r)
        return r

    def test_buckets_sum_to_e2e_everywhere(self):
        for name in sorted(os.listdir(TRACES)):
            r = self.run_of(name)
            self.assertAlmostEqual(r["bucket_sum_sec"], r["e2e_sec"], delta=0.01, msg=name)

    def test_serial_queue_vs_concurrent_sums(self):
        ser, con = self.run_of("serial-queue"), self.run_of("concurrent")
        # analytic (parallel_batch): serial 500+400+800+1200+blob100+fail queued 200 = 3200 ms
        self.assertAlmostEqual(ser["work"]["mcp_sum_sec"], 3.2, delta=0.05)
        # concurrent: 500+3x400+100+100 = 1900 ms
        self.assertAlmostEqual(con["work"]["mcp_sum_sec"], 1.9, delta=0.05)
        self.assertGreater(ser["work"]["mcp_sum_sec"], ser["work"]["mcp_union_sec"])

    def test_flags(self):
        self.assertEqual(self.run_of("hung-call")["flags"]["hung_mcp"], 1)
        self.assertFalse(self.run_of("hung-call")["eligible"])
        sub = self.run_of("subagent")
        self.assertTrue(sub["flags"]["subagent_present"])
        self.assertFalse(sub["decomposable"])
        self.assertGreaterEqual(self.run_of("failed-call")["flags"]["is_error_results"], 2)
        self.assertTrue(self.run_of("concurrent")["eligible"])


class TestSimulation(unittest.TestCase):
    """Regression simulation behavior: determinism, noise modes and detection."""

    def test_zero_noise_matches_analytic_mcp_union(self):
        old = sim.JITTER_MS
        sim.JITTER_MS = 0.0
        try:
            _, mcp = sim.one_run(random.Random(1), 0.0)
            _, mcp_inj = sim.one_run(random.Random(1), 500.0)
        finally:
            sim.JITTER_MS = old
        # 50 + 100 + 800 + max(100,50)+... steps are sequential: 50,100,800,100,400,100,50
        self.assertAlmostEqual(mcp, 1.6, places=6)
        self.assertAlmostEqual(mcp_inj - mcp, 1.5, places=6)  # 3 payload calls x 500 ms

    def test_seeded_reproducible_and_labelled(self):
        outs = []
        for _ in range(2):
            buf = io.StringIO()
            with contextlib.redirect_stdout(buf):
                sim.main(["--seeds", "20"])
            outs.append(buf.getvalue())
        self.assertEqual(outs[0], outs[1])
        self.assertIn("SIMULATION ONLY", outs[0])
        self.assertIn("ASSUMED", outs[0])

    def test_decomp_sees_injection_without_false_alarms(self):
        self.assertEqual(sim.experiment(5, 500, 50)["decomp"], 1.0)
        self.assertEqual(sim.experiment(5, 0, 50)["decomp"], 0.0)

    def test_e2e_comparator_floor_only_rule(self):
        # same thresholds as compare_runs: <200ms delta or <10% is not a regression
        self.assertFalse(sim.regression([100.0] * 3, [100.15] * 3))
        self.assertFalse(sim.regression([100.0] * 3, [105.0] * 3))
        self.assertTrue(sim.regression([10.0] * 3, [12.0] * 3))


class TestReproduce(unittest.TestCase):
    """The reproduce script succeeds on the committed outputs."""

    def test_reproduce_sh_exits_zero(self):
        p = subprocess.run(["bash", os.path.join(ART, "reproduce.sh")], capture_output=True, text=True)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)


if __name__ == "__main__":
    unittest.main()
