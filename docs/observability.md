# Monitoring the CID backend

## Enable the listener

Add these settings to the existing `[observe]` section of the daemon TOML.
Keep the registry API on its own port.

```toml
[observe]
health_bind = "127.0.0.1:9100"
tick_timeout_secs = 60
api_bind = "127.0.0.1:9101"
```

Nonempty `CID_HEALTH_BIND` and `CID_TICK_TIMEOUT_SECS` override the file.
Without a health bind the daemon skips the listener. Use a loopback address
for local probes. The endpoints expose Process identities and error details
without authentication. Port `0` selects an ephemeral port logged by `health.listen`.

## Probe behavior

| Situation | GET /healthz | GET /readyz | /stats not_ready_reason |
|---|---|---|---|
| First tick still within its time budget | 200 | 503 | `starting` |
| Deadline reached with no completed tick | 503 | 503 | `tick_timeout` |
| Tip, execution dependency or scan infrastructure failed | 200 | 503 | `scan_failed` |
| No Process workers | 200 | 503 | `no_processes` |
| At least one worker failed or could not run | 200 | 503 | `process_unhealthy` |
| All workers healthy, including an idle scan | 200 | 200 | `null` |

The HTTP listener checks monotonic elapsed time on each request. The first
deadline runs from monitor initialization and allows `tick_timeout_secs`
(default 60, minimum 1). Subsequent deadlines allow the configured poll
interval plus the timeout from the last completion. With a 5-second poll
interval and a 60-second timeout, a gap of 65 seconds marks the loop stale.
Size this budget for all workers and sequential RPC calls in a normal round.

A completed tick clears staleness even when it reports an RPC failure.
Only a successful check of every active worker restores readiness. A failed
worker does not stop its healthy peers from running. The probes report
state without cancelling transactions or restarting the daemon.

```bash
curl -fsS http://127.0.0.1:9100/healthz
curl -fsS http://127.0.0.1:9100/readyz
curl -fsS http://127.0.0.1:9100/stats | jq '{ready, stale, not_ready_reason, last_error, processes}'
curl -fsS http://127.0.0.1:9100/metrics
```

`cid sequencer status --json` checks both probes and requires a valid,
nonempty registry at `GET /v1/processes`. A failed check sets `ok=false`
and exit status 1. For a daemon with the registry listener disabled,
query the monitoring endpoints directly.

## JSON snapshot

`GET /stats` retains the daemon totals `ticks`, `scanned`, `skipped`,
`submitted`, `conflicts`, the current `pending_in_flight` sum, `last_tick_at`,
`last_error` and `ready`. Check `not_ready_reason` and `stale` first.
`scan_ok` describes scan infrastructure alone. The top-level error prioritizes
global failures and unhealthy workers over recoverable conflicts.

`processes` contains one entry per worker as of the last completed tick, sorted
by `process_type_hash`. Match this field to the registry's `identity_type_hash`.
Registration changes appear after the loop applies them. A worker draining
pending transactions can remain visible until its removal completes.

Each entry reports `healthy`, `status`, `last_error`, the four work counters,
`pending_in_flight`, `last_success_at` (last healthy round, including idle) and
`last_submit_at` (last acknowledged submission). Timestamps are Unix milliseconds
at tick completion. Missing Process timestamps are `null`. Errors describe
the latest tick. Counters and timestamps reset on restart. Removing a worker
drops its series and history when the next snapshot excludes it.

| Worker status | Interpretation |
|---|---|
| `healthy` | Checked successfully. Normal pending occupancy, no assembly result, a conflict or an isolated skipped chunk can occur while healthy. |
| `stale` | The previous healthy result expired. All workers report `healthy=false` until the loop progresses. |
| `not_checked` / `updating` | An earlier failure prevented the check, or a registration change is pending. |
| `resolve_failed` | Check the Process state, code cell and CID binding. |
| `quarantined` | Exit 41 quarantined this state and code pair. |
| `unfunded` | The audited example returned exit 37 with no fee headroom. Check for a replacement state or code cell. |
| `ssri_failed` | Context, batch plan, all attempted handle calls or assembly failed. |
| `scan_failed` | The worker's indexer scan failed. |
| `batch_failed` | Inspect the validation, dry-run or submission error. |
| `pending_unavailable` | A status or canonical block check could not confirm pending state. |
| `worker_unavailable` | Check the worker thread and batch channel. |

## Prometheus

`GET /metrics` keeps the existing `cid_backend_` series and adds
`cid_backend_tick_stale` and `cid_backend_processes`. The following series
use the prefix `cid_backend_process_` and the single label `process_type_hash`.

| Suffixes | Type |
|---|---|
| `healthy`, `quarantined`, `unfunded` | 0/1 gauges |
| `scanned_total`, `skipped_total`, `submitted_total`, `conflicts_total` | Counters |
| `pending_in_flight` | Gauge |
| `last_success_at_ms`, `last_submit_at_ms` | Unix millisecond gauges, zero until first occurrence |

The HTTP thread reads an in-memory snapshot independently of worker locks
and RPC. It accepts up to 32 simultaneous connections, rejects excess clients
with 503, limits request headers to 8 KiB and enforces a two-second total
header deadline. Requests with bodies receive 413.

## Logs

`RUST_LOG` defaults to `info`. Set `RUST_LOG=cid_backend=debug` for more detail.
`CID_LOG_FORMAT` defaults to `json` and accepts `pretty` or `text`.
Filter the `cid_backend` target on its `event` field.

| Event | When to inspect |
|---|---|
| `config.loaded`, `config.load_failed`, `genesis.verified`, `genesis.mismatch`, `health.listen` | Startup and network selection |
| `tick.start`, `tick.end` | Round boundaries, work counts, `scan_ok`, worker and unhealthy counts |
| `tip.unavailable`, `code_deps.unavailable`, `scan.unavailable`, `scan.wrap_failed` | RPC and indexer failures |
| `worker.code_resolve_miss`, `process.resolve_miss`, `process.incompatible_state` | State and code resolution |
| `ssri.new_context_failed`, `ssri.batch_failed`, `ssri.batch_invalid`, `ssri.context_too_large` | SSRI setup |
| `ssri.handle_failed`, `ssri.handle_skipped`, `ssri.handle_all_skipped`, `assemble.none` | Chunk processing and empty assembly |
| `assemble.batch_failed`, `assemble.invalid`, `assemble.process_unfunded`, `process.unhealthy` | Assembly, funding and quarantine |
| `submit.ok`, `pending.admission_unconfirmed`, `pending.committed`, `pending.settled` | Submission and confirmation |
| `pending.status`, `pending.noncanonical`, `pending.block_lookup`, `pending.dropped`, `pending.reorg`, `reorg.tip_rewind` | Pending transaction reconciliation |

For rejected transactions and conflicts, inspect the worker's `last_error`
and counters. The current worker delegates refund construction to
`Process.assemble`. Legacy filter refund events are retired.
