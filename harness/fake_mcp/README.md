# fake_mcp: deterministic local MCP server

Stdlib-only stdio MCP server with fixed latencies/payloads, for validating timing
decomposition and truncation handling without a live service.

- `server.py [--serial|--concurrent] [--config tools.json] [--log truth.jsonl]`
  - Tools: `echo`, `slow`, `payload`, `blob(bytes)` (default 30000 chars, truncation path),
    `fail` (JSON-RPC error), `fail_tool` (`isError:true`), `hang` (never replies).
  - Every call accepts `latency_ms` / `bytes` args to override config.
  - `--serial` = one call at a time (mimics a queueing gateway, so batch calls include queue wait);
    `--concurrent` (default) = no queue.
  - `--log` writes server-side ground truth (recv/start/end epoch s, queue_wait_ms).
- `run_schedule.py SCHEDULE.json [--serial] [--out F]` replays a schedule; steps fire at
  `at_ms`, all calls in a step are issued simultaneously (parallel batch). Emits JSONL with
  `t_pre`/`t_post` (hook-style Pre/Post epoch times) per call.
- `schedules/parallel_batch.json`: 1 call (500 ms), then a batch of 3x400 ms, then blob+fail.
- Tests: `python3 -m unittest discover -s harness/fake_mcp/tests` (about 9 s).

## Worked example: validating time_decomposition

Expected values are known analytically for schedule `parallel_batch.json`'s batch step
(3 calls, each 400 ms of work, issued together):

| mode | per-call latency | MCP sum | MCP union (wall) |
|---|---|---|---|
| `--concurrent` | 400, 400, 400 ms | 1200 ms | ~400 ms |
| `--serial` | 400, 800, 1200 ms | 2400 ms | ~1200 ms |

```
python3 harness/fake_mcp/run_schedule.py harness/fake_mcp/schedules/parallel_batch.json \
    --serial --out /tmp/serial.jsonl
python3 harness/fake_mcp/run_schedule.py harness/fake_mcp/schedules/parallel_batch.json \
    --concurrent --out /tmp/conc.jsonl
```

Convert `t_pre`/`t_post` into the decomposer's inputs (as `tool_timings.jsonl` Pre/Post
records, or stream tool_use/tool_result times), then check:

1. Serial: Sum of latencies for the batch ~2400 ms but union ~1200 ms (the sum-vs-union
   gap is the overlap/queue effect).
2. Concurrent: Sum ~1200 ms, union ~400 ms.
3. Buckets are non-overlapping: model + mcp + local + other == wall (here local/model are
   0, so MCP union plus idle gaps must equal the schedule wall time within tolerance ~150 ms).
4. `blob` returns 30000 chars: a harness capped at ~23K should flag payload as a lower bound.
5. `fail` counted as an error; `hang` (add `{"tool":"hang"}` to a step with `--timeout-s 5`)
   shows `timeout:true` and no Post record, which the decomposer must handle.
