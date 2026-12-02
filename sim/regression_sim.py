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
"""Injected-regression experiment, run as a SIMULATION on the fake MCP server model.

*** THIS IS A SIMULATION. Tool latencies come from a virtual-time replay of the fake_mcp
*** server (plus assumed jitter). Model time is NOT measured: it is DRAWN from an assumed
*** distribution (below). The detection / false-alarm numbers therefore characterise the
*** comparators under those assumptions, not any real deployment.

Experiment: baseline = N scripted runs; candidate = N scripted runs where tool `payload`
(called 3 times per run) has +INJECT_MS added per call. Two comparators, both using the
compare_runs.py rule (REGRESSION iff delta >= MIN_DELTA_MS and delta% >= THRESHOLD_PCT,
on the median over the N runs):
  e2e  : metric = end-to-end seconds of each run (no decomposition)
  decomp: metric = MCP union wall time of each run (time_decomposition's tool-interval
          union; model time is excluded by construction)
inject=0 rows are A/A comparisons: the REGRESSION rate there is the false-alarm rate.

Assumed noise model (documented, not measured):
  per-turn model time  ~ LogNormal(median MODEL_MEDIAN_S, sigma MODEL_SIGMA)
  per-run load factor  ~ LogNormal(median 1, sigma RUN_SIGMA), multiplies all turns of a run
  fake-server latency jitter ~ Normal(0, JITTER_MS) per call, clipped at 0

Usage: regression_sim.py [--seeds 500] [--json]
"""
import argparse
import json
import math
import os
import random
import statistics
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)  # repository root: holds harness/ and make_example_traces.py
sys.path.insert(0, os.path.join(ROOT, "harness"))
sys.path.insert(0, ROOT)
import compare_runs  # noqa: E402  (classify + thresholds)
from make_example_traces import VirtualServer  # noqa: E402
from time_decomposition import union, length  # noqa: E402

MODEL_MEDIAN_S = 6.0
MODEL_SIGMA = 0.35
RUN_SIGMA = 0.15
JITTER_MS = 10.0
TARGET = "payload"
SCRIPT = [  # one fake_mcp schedule step per model turn (same format as fake_mcp schedules)
    [("echo", {})],
    [("payload", {})],
    [("slow", {"latency_ms": 800})],
    [("payload", {}), ("echo", {})],
    [("slow", {"latency_ms": 400}), ("slow", {"latency_ms": 400}), ("slow", {"latency_ms": 400})],
    [("payload", {})],
    [("echo", {})],
]
INJECTS_MS = (0, 100, 250, 500)
NS = (3, 5, 10)


def one_run(rng, inject_ms):
    """Return (e2e_sec, mcp_union_sec) for one scripted run."""
    srv = VirtualServer(serial=False)
    load = rng.lognormvariate(0.0, RUN_SIGMA)
    t = 0.0
    ivs = []
    for step in SCRIPT:
        t += load * rng.lognormvariate(math.log(MODEL_MEDIAN_S), MODEL_SIGMA)  # model turn
        ends = []
        for tool, args in step:
            extra = inject_ms if tool == TARGET else 0.0
            base = args.get("latency_ms", srv.tools[tool]["latency_ms"])
            lat = max(0.0, base + extra + rng.gauss(0, JITTER_MS))
            res = srv.call(tool, {"latency_ms": lat}, t)
            ivs.append((res["start"], res["end"]))
            ends.append(res["end"])
        t = max(ends)
    t += load * rng.lognormvariate(math.log(MODEL_MEDIAN_S), MODEL_SIGMA)  # final turn
    return t, length(union(ivs))


def regression(base_vals, cand_vals):
    """True if the candidate median is flagged a regression versus the baseline median."""
    b, c = statistics.median(base_vals), statistics.median(cand_vals)
    d_ms = (c - b) * 1000.0
    d_pct = d_ms / (b * 1000.0) * 100.0 if b else 0.0
    return compare_runs.classify(d_pct, d_ms) == "REGRESSION"


def experiment(n, inject_ms, seeds):
    """Fraction of seeded trials in which each method (end-to-end, decomposition) detects an injected delay."""
    hits = {"e2e": 0, "decomp": 0}
    for s in range(seeds):
        rng = random.Random(f"{n}/{inject_ms}/{s}")
        base = [one_run(rng, 0.0) for _ in range(n)]
        cand = [one_run(rng, float(inject_ms)) for _ in range(n)]
        hits["e2e"] += regression([x[0] for x in base], [x[0] for x in cand])
        hits["decomp"] += regression([x[1] for x in base], [x[1] for x in cand])
    return {k: v / seeds for k, v in hits.items()}


def main(argv=None):
    """Command-line entry point."""
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--seeds", type=int, default=500)
    ap.add_argument("--json", action="store_true")
    a = ap.parse_args(argv)
    rows = []
    for n in NS:
        for inj in INJECTS_MS:
            r = experiment(n, inj, a.seeds)
            rows.append({"n_per_side": n, "inject_ms_per_call": inj,
                         "e2e_rate": round(r["e2e"], 4), "decomp_rate": round(r["decomp"], 4)})
    if a.json:
        print(json.dumps(rows, indent=2))
        return 0
    base_mcp = statistics.median(one_run(random.Random(0), 0.0)[1] for _ in range(1))
    print("SIMULATION ONLY: tool latencies replay the fake_mcp server model; model time is ASSUMED, not measured.")
    print(f"Assumed model time: per-turn LogNormal(median={MODEL_MEDIAN_S}s, sigma={MODEL_SIGMA}), "
          f"per-run load LogNormal(sigma={RUN_SIGMA}), fake-server jitter N(0,{JITTER_MS}ms).")
    print(f"Script: {len(SCRIPT)} turns, tool '{TARGET}' called 3x/run (so +X ms/call = +3X ms of MCP work), "
          f"baseline MCP union ~{base_mcp:.2f}s.")
    print(f"Comparator rule (harness/compare_runs.py): REGRESSION iff delta >= {compare_runs.MIN_DELTA_MS:g} ms "
          f"and >= {compare_runs.THRESHOLD_PCT:g}%, on the median of N runs/side. Seeds per cell: {a.seeds}.")
    print("inject=0 rows are A/A: the rate there is the FALSE-ALARM rate; other rows are the DETECTION rate.")
    print()
    print(f"{'N/side':>6} {'inject ms/call':>14} {'E2E-only':>9} {'decomposition':>14}  kind")
    for r in rows:
        kind = "false-alarm" if r["inject_ms_per_call"] == 0 else "detection"
        print(f"{r['n_per_side']:>6} {r['inject_ms_per_call']:>14} {r['e2e_rate']:>9.3f} "
              f"{r['decomp_rate']:>14.3f}  {kind}")
    print()
    print("Reading: the decomposition metric excludes model time by construction, so it is insensitive to the assumed")
    print("model noise; the E2E comparator is limited by it. Real model-time variance is not measured here.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
