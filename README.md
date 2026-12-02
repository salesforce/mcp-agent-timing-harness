# mcp-agent-timing-harness

[![CI](https://github.com/salesforce/mcp-agent-timing-harness/actions/workflows/ci.yml/badge.svg)](https://github.com/salesforce/mcp-agent-timing-harness/actions/workflows/ci.yml)

A reference implementation of a method for measuring agent workflows that call tools over the
[Model Context Protocol](https://modelcontextprotocol.io) (MCP). It records every tool call with
hook-level timestamps, attributes the run's wall-clock time to non-overlapping buckets that sum
exactly to the end-to-end time, separates "did the plumbing work" from "did the agent reach its
goal", and refuses to compare runs that happened in different environments.

It was developed at Salesforce. It is a measurement method and a reference implementation, not a
product, and it makes no network calls of its own. A deterministic synthetic MCP server and
synthetic example traces are included, so every table in this repository can be regenerated
without a network, a model provider or any private service.

> **Client support.** The hook and the run-directory layout target one agent client,
> [Claude Code](https://docs.anthropic.com/en/docs/claude-code). The analyzers read plain JSON-lines
> files and are client-agnostic in principle; supporting another client means writing an equivalent
> hook and driver. Cross-client numbers are not claimed.

## Why

Agent latency is easy to measure badly. Summing per-call latencies overstates wall-clock time when
calls overlap. Hook timestamps differ from server timestamps. Comparing two runs that used a
different model, client version or tool set measures the environment, not the change. This
harness addresses those three problems:

1. **Attribution.** Each instant of a run is assigned to exactly one bucket (see
   [Metric definitions](#metric-definitions)), so the buckets sum to the end-to-end time by
   construction.
2. **Clock check.** `hook_overhead.py` compares the hook clock with the server's own reference
   clock, so the offset of the instrumentation is measured instead of assumed.
3. **Comparison guard.** `compare_runs.py` refuses to print a latency delta between runs whose
   environment manifests differ, unless the difference is declared as the factor under study.

## Related projects

These projects address neighbouring questions, and are complementary:

- Salesforce AI Research's MCP-Universe and
  MCPEval measure whether agents complete tasks with MCP servers.
- `tracelab` parses agent traces into views for human observers.
- MCP-Bench and ProMCP benchmark or profile public MCP servers.

This repository is aimed at a different question: where the wall-clock time of one agent workflow
went, how far the instrumentation clock can be trusted, and whether two runs may be compared at all.

## Installation

Requirements: Python 3.10 or newer and nothing else. The runtime uses the standard library only,
and nothing is downloaded.

```
git clone https://github.com/salesforce/mcp-agent-timing-harness.git
cd mcp-agent-timing-harness
```

`flake8` is needed only for development (`pip install -r requirements-dev.txt`).

## Usage

### 1. Replay the shipped example traces (no network, no model)

```
./reproduce.sh
```

This regenerates the example traces, runs the analyzers and the seeded regression simulation
(with assumed noise), writes the tables to a scratch directory and diffs them against
`expected/`. Success prints `OK: all tables identical to expected` and exits 0. Use
`./reproduce.sh --update` to rewrite `expected/` after an intentional change, and review the diff.

To inspect one example run:

```
python3 harness/time_decomposition.py example-traces/serial-queue
python3 harness/time_decomposition.py example-traces/serial-queue --json
cp -R example-traces/serial-queue /tmp/serial-queue   # analyze_run.py writes its outputs into the run directory
python3 harness/analyze_run.py /tmp/serial-queue
```

### 2. Use the synthetic server and schedule replayer

`harness/fake_mcp/server.py` is a stdio MCP server with fixed latencies and payloads (tools `echo`,
`slow`, `payload`, `blob`, `fail`, `fail_tool`, `hang`). `--serial` serializes calls to mimic a
queueing gateway; `--concurrent` (default) does not. `harness/fake_mcp/run_schedule.py` replays a
schedule against it without any client or model:

```
python3 harness/fake_mcp/run_schedule.py harness/fake_mcp/schedules/parallel_batch.json \
    --serial --out /tmp/serial.jsonl
```

See [`harness/fake_mcp/README.md`](harness/fake_mcp/README.md) for the analytic expectations.

### 3. Measure a live run (optional; needs a client and a model provider)

A live run is not covered by `./reproduce.sh`; only the server side is deterministic.

1. Register the synthetic server, or your own, with your agent client.
2. Register `harness/hooks/tool_timing_hook.py` for `PreToolUse`, `PostToolUse` and
   `PostToolUseFailure`, matching your MCP tools (for example `mcp__fake-mcp__.*`). The hook reads
   `TIMING_LOG` (output `.jsonl` path) and `HOOK_PHASE`; it never blocks a call and always exits 0.
   Example, in the client's `settings.json` (replace the two paths):

```json
{
  "hooks": {
    "PreToolUse": [{"matcher": "mcp__fake-mcp__.*", "hooks": [{"type": "command",
      "command": "HOOK_PHASE=PreToolUse TIMING_LOG=/path/to/run/tool_timings.jsonl python3 /path/to/harness/hooks/tool_timing_hook.py"}]}],
    "PostToolUse": [{"matcher": "mcp__fake-mcp__.*", "hooks": [{"type": "command",
      "command": "HOOK_PHASE=PostToolUse TIMING_LOG=/path/to/run/tool_timings.jsonl python3 /path/to/harness/hooks/tool_timing_hook.py"}]}],
    "PostToolUseFailure": [{"matcher": "mcp__fake-mcp__.*", "hooks": [{"type": "command",
      "command": "HOOK_PHASE=PostToolUseFailure TIMING_LOG=/path/to/run/tool_timings.jsonl python3 /path/to/harness/hooks/tool_timing_hook.py"}]}]
  }
}
```

   Check the hook-configuration format against your client version; it can change between releases.
3. Run the workload so that the run directory contains `tool_timings.jsonl` (from the hook),
   `stream.jsonl` (the client's stream-json transcript), `result.json` (the final result envelope)
   and `run_meta.json` (shell-measured end-to-end time and exit code).
4. Analyze it:

```
python3 harness/analyze_run.py <run_dir>
python3 harness/time_decomposition.py <run_dir> --json
python3 harness/hook_overhead.py <run_dir>      # needs the server's --log file as server_truth.jsonl
python3 harness/manifest.py write <run_dir>     # record the environment
# optional: --tools-list tools.json (a saved tools/list response) adds a tool-description hash to the manifest
python3 harness/compare_runs.py <baseline_run> <candidate_run>
```

### Configuration

Everything workload-specific is optional and has a neutral default:

| Variable | Meaning |
|---|---|
| `TIMING_STAGE_MAP` | JSON file `{"stages": {tool_suffix: stage}, "substeps": {tool_suffix: label}}` that groups tools into named stages. Without it every tool is in stage `Other`. |
| `TIMING_GOAL_TOOL`, `TIMING_GOAL_COUNT` | Tool-name suffix whose successful calls define the task goal, and how many are required (default 1). Unset: no goal check. |
| `TIMING_FINAL_TOOL` | Tool-name suffix that must succeed at least once for the run to count as having reached its final step. |
| `TIMING_FAILURE_MARKERS` | Comma-separated phrases; if the final result text contains one, the task check fails. |
| `THRESHOLD_PCT`, `MIN_DELTA_MS` | Regression thresholds for `compare_runs.py` (defaults 10 % and 200 ms). |
| `TIMING_UNATTRIBUTED_FLOOR_SEC`, `TIMING_COVERAGE_MIN`, `TIMING_DISPATCH_ALLOWANCE_SEC` | Coverage-flag tuning: absolute floor in seconds (default 30), minimum covered fraction of E2E (default 0.95), and per-call dispatch gap forgiven in seconds (default 1). Defaults are placeholders. |
| `TIMING_HUNG_SEC` | Seconds after which a Pre with no Post is flagged hung (default 100; keep it below your client's tool timeout). |
| `COMPARE_OUTPUT_DIR` | Where `compare_runs.py` writes `comparison.json` (default `./comparison-output`). |

## Testing

```
python3 -m unittest discover -s tests                    # unit tests, golden outputs, config, guard
python3 -m unittest discover -s harness/fake_mcp/tests   # synthetic server tests (about 9 s)
./reproduce.sh                                           # byte-for-byte table check
python3 -I redaction_scan.py --allowlist redaction_allowlist.txt .   # leak scan of the tree
flake8                                                   # needs requirements-dev.txt
```

The same steps run in CI on Python 3.10 and 3.12 (`.github/workflows/ci.yml`).

## Metric definitions

Each run is one timeline from process start to process end, `E2E`. The decomposition labels every
instant with exactly one bucket:

| Bucket | Instants that are |
|---|---|
| `model_only` | inside a model request span, in no tool call |
| `concurrent` | inside a model span and a tool call (clients start a tool while the model is still streaming) |
| `mcp_only` | inside an MCP call, not in a model span |
| `local_only` | inside a non-MCP tool call (shell, file read), not in a model span or MCP call |
| `unattributed` | none of the above: startup, teardown, hook spawn, and client dispatch gaps before each call |

By construction `E2E = model_only + concurrent + mcp_only + local_only + unattributed`. Turn 1
starts at the first assistant event, not at process start, so model time is a slight lower bound.

**Why sums of call latency overstate wall-clock time.** The sum of per-call MCP latency counts
overlapping calls once each, so three parallel 400 ms calls sum to 1200 ms but occupy about 400 ms
of wall-clock. Such sums are reported as "work" figures and never as wall-clock time. Behind a
serializing gateway, per-call latency also includes queue wait, so only the interval union is a
valid wall-clock figure for MCP.

**Two verdicts per run.** *Pre-flight* asks whether the plumbing worked (the hook fired, every Pre
paired with a Post, session ids agree, no interactive prompt, result envelope present). *Task* asks
whether the agent reached its goal, using the optional goal checks above. A run counts toward a
sample only if both pass.

**Payload truncation.** Some clients truncate large tool results before hooks see them, so recorded
payload sizes are a lower bound above the truncation size. The synthetic server's `blob` tool
(default 30000 characters) exercises this.

**Tool errors** are split into `is_error_harness_induced` (client permission or parser refusal of a
local tool), `is_error_server` (an MCP tool returned an error) and `is_error_local_other`.

**Comparison guard.** `compare_runs.py` compares each run's `run_manifest.json` (or, for runs
without one, the client's `system:init` event) on model id, client version, tool count, MCP server
set, skill hash, tool-description hash and configuration-script hash. Any mismatch gives the verdict
`REFUSED_ENV` and exit code 1. `--vary KEY` declares an intended factor, and `--allow-env-mismatch`
overrides the refusal and records it.

**Hook clock.** The Pre hook stamps a time shortly before the server receives the call; the Post
hook can arrive later than the server's reply by an amount that does not scale with latency, so the
hook interval overstates server time by a roughly constant offset per call. `hook_overhead.py`
reports these offsets from a run directory that also holds the server's reference log. Measure
them for your own client and machine before relying on absolute numbers.

## Limitations

- **Client coupling.** The hook and the run-directory layout target one client (Claude Code).
- **Simulation is not measurement.** The synthetic server shows that the harness detects known
  injected latency, retry and payload regressions. Effect sizes on the synthetic server do not
  transfer to real deployments. The simulation's noise parameters are assumed, not measured.
- **Subagent runs** are not decomposable (their request time lands in the parent total) and are
  flagged ineligible.
- **Coverage flag.** A run is flagged `low_coverage` (ineligible) only if its unexplained time (unattributed time minus a per-call dispatch allowance) exceeds an absolute floor and a share of E2E. The defaults are placeholders, not validated values; set them for your client (see Configuration).
- **Parallel dispatch.** Whether a client issues parallel tool calls concurrently or one after
  another depends on the client; check this before reading queue-wait effects into a live run.
- **Small samples.** The harness reports per-run measurements. It makes no statistical claim; use
  enough runs per condition for your own question.
- **Truncation.** Payload sizes are a lower bound above the client's truncation size.

## Repository layout

| Path | Content |
|---|---|
| `harness/analyze_run.py`, `time_decomposition.py`, `hook_overhead.py` | Analyzers |
| `harness/compare_runs.py`, `manifest.py` | Comparison guard and environment manifest |
| `harness/hooks/tool_timing_hook.py` | Pre/Post hook that records timestamps |
| `harness/fake_mcp/` | Synthetic stdio MCP server, schedule replayer, schedules, tests |
| `sim/regression_sim.py` | Seeded injected-regression simulation |
| `example-traces/`, `expected/` | Synthetic run directories and the outputs `reproduce.sh` diffs against |
| `tests/` | Unit tests |
| `redaction_scan.py`, `redaction_allowlist.txt` | Leak scanner for a release tree (generic secret and host rules; add site-specific terms with `--deny-pattern REGEX`) and its reviewed allowlist |
| `make_example_traces.py` | Deterministic generator for `example-traces/` |

## Contributing, security, license

See [CONTRIBUTING.md](CONTRIBUTING.md), [SECURITY.md](SECURITY.md) and
[CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md). Licensed under the Apache License 2.0; see
[LICENSE.txt](LICENSE.txt). To cite this software, see [CITATION.cff](CITATION.cff).
