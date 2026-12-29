# Monitoring the CID backend

For the ready-to-import Grafana dashboard, Prometheus scrape configuration
and alert thresholds, see the [monitoring setup and runbook](monitoring.md).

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
| `pending_unavailable` | Pending state could not be verified. This includes a tip rewind during the check or a reported commit above the fresh tip. This failure takes precedence over `updating` while a deletion waits for pending transactions. |
| `worker_unavailable` | Check the worker thread and batch channel. |

When a registration or deletion cancels a dispatched batch before submission,
the worker counts the skipped Intentions and reports `updating`. An earlier
`pending_unavailable` result and its diagnostic survive the cancellation.
Once submission has been admitted, the worker records the actual outcome.

## Prometheus

`GET /metrics` keeps the existing `cid_backend_` series and adds
`cid_backend_tick_stale` and `cid_backend_processes`. The following series
use the prefix `cid_backend_process_` and the single label `process_type_hash`.

| Suffixes | Type |
|---|---|
| `checked`, `healthy`, `quarantined`, `unfunded` | 0/1 gauges |
| `scanned_total`, `skipped_total`, `submitted_total`, `conflicts_total` | Counters |
| `pending_in_flight` | Gauge |
| `last_success_at_ms`, `last_submit_at_ms` | Unix millisecond gauges, zero until first occurrence |

`checked` is zero for `not_checked`, `updating` and `stale` snapshots.
These workers block readiness. A worker-specific failure requires both
`checked=1` and `healthy=0` with an active loop.

The HTTP thread reads an in-memory snapshot independently of worker locks
and RPC. It accepts up to 32 simultaneous connections, rejects excess clients
with 503, limits request headers to 8 KiB and enforces a two-second total
header deadline. Requests with bodies receive 413.

### RPC

The `rpc` object in `/stats` contains `requests`, `errors`, `error_ratio` and a `series` array.
Each series also includes a `request_duration_seconds` histogram. Prometheus
exports `cid_backend_rpc_requests_total`, `cid_backend_rpc_errors_total`,
`cid_backend_rpc_error_ratio` and `cid_backend_rpc_request_duration_seconds`
by `endpoint` (`node` or `indexer`) and `method`. Unrecognized methods share
the `other` label. URLs, request arguments and error strings never become labels.

Each completed HTTP call counts once, including host queries, pagination,
background sampling and dry-run fallbacks. Timing includes response decoding.
Errors cover transport, HTTP, invalid JSON, RPC error envelopes, missing
results and invalid dry-run responses. A valid RPC result can still fail
later validation by a worker. RPC counters advance independently of ticks.
The ratio is errors divided by requests since startup, with zero before the
first request. For a rolling five-minute ratio on active methods, use

```promql
rate(cid_backend_rpc_errors_total[5m])
  / (rate(cid_backend_rpc_requests_total[5m]) > 0)
```

### Transactions and SSRI

The following series use `cid_backend_` for daemon totals and
`cid_backend_process_` with `process_type_hash` for individual workers.
Removing a Process preserves daemon totals. In JSON, read `transactions`
and `ssri_failures` at the root or within a Process. The existing `submitted`
and `conflicts` fields count acknowledged sends and conflicts.

| Prometheus suffix | Meaning |
|---|---|
| `transactions_ambiguous_total` | Send response uncertain. The daemon tracks the local transaction hash. |
| `transactions_rejected_total` | New permanent preflight or submission rejection. Cached skips add nothing. |
| `transactions_policy_rejected_total` | Temporary pool policy rejection during preflight or send, eligible for retry. |
| `transactions_committed_total` | First node report of inclusion for a tracked send. |
| `transactions_settled_total` | Canonical block verified and configured confirmation depth reached. |
| `transactions_dropped_total` | Pending transaction released as missing, rejected or dropped before observed inclusion. |
| `transactions_reorged_total` | Previously included transaction released after disappearing. |
| `confirming` | Pending transactions verified on the canonical chain and awaiting depth. |
| `oldest_pending_age_seconds` | Age of the oldest tracked send at scrape time, zero when empty. |
| `transaction_commit_duration_seconds` | Histogram from send start to first reported inclusion. |
| `transaction_confirmation_duration_seconds` | Histogram from send start to verified settlement. |
| `ssri_failures_total` | All SSRI failures, including a zero baseline before the first failure. Use this counter for rolling increases. |
| `ssri_errors_total{stage,reason}` | Breakdown by stage and reason. Each series appears on its first failure. |

Durations use monotonic time and include polling delay. A transaction can
commit and settle in one tick. A repeated status adds no new observation.
An RPC failure or a noncanonical block never produces a settlement sample.
See [confirmation rules](confirmation.md) for occupancy and restart behavior.
JSON histograms expose `bounds`, `cumulative_counts`, `count` and `sum` in seconds.
The total count includes values beyond the largest finite bucket.
For the 95th percentile of time to settlement over the last hour, use

```promql
histogram_quantile(0.95, sum by (le) (rate(cid_backend_transaction_confirmation_duration_seconds_bucket[1h])))
```

`ssri_failures[stage][reason]` reports nonzero counts. Stages are
`new_context`, `batch`, `handle` and `assemble`. Reasons are
`method_not_found`, `incompatible`, `unusable`, `context_too_large`,
`invalid_plan`, `exit_37` and `exit_41`. A failed handle chunk counts once,
even if other chunks succeed. Skipped oversized inputs, empty assembly
results and cached quarantine checks generate no additional failure.

### Intention backlog

With monitoring enabled and registered workers present, a background thread
pages through the configured CID lock in ascending order without cell data.
It uses its own cursor and starts another scan no sooner than 30 seconds
after the previous one completes. A completed tick publishes the result.
Scrapes perform no RPC. This adds Indexer reads even when nobody scrapes.

`intentions_backlog` counts distinct live, routable Intention outpoints for
registered Processes, excluding unsupported user locks and consumed inputs
still held locally, including those retained against Indexer lag. It includes
work waiting on an unhealthy Process. The count is a sample across pages,
so it may lag the chain. `backlog_sampled_at` is Unix time in milliseconds.
Use `cid_backend_backlog_available` to distinguish a measured zero from a
missing value. When available, Prometheus also reports
`cid_backend_backlog_sampled_at_ms`, `cid_backend_intentions_backlog` and
`cid_backend_process_intentions_backlog{process_type_hash}`.

The sampler allows 2,000 nonempty pages of up to 50 cells each, 8 MiB of
cursor history and 60 seconds per scan. An outstanding request may finish
later. A failed or incomplete scan, a changed worker set, a stale loop or
an expired sample yields JSON `null` and omits the backlog values from
Prometheus. Samples expire after 120 seconds or two poll intervals, whichever
is longer. Availability alone never changes probe status.

## Logs

`RUST_LOG` defaults to `info`. Set `RUST_LOG=cid_backend=debug` for more detail.
`CID_LOG_FORMAT` defaults to `json` and accepts `pretty` or `text`.
Filter the `cid_backend` target on its `event` field.

| Event | When to inspect |
|---|---|
| `config.loaded`, `config.load_failed`, `genesis.verified`, `genesis.mismatch`, `health.listen` | Startup and network selection |
| `tick.start`, `tick.end` | Round boundaries, work counts, `scan_ok`, worker and unhealthy counts |
| `tip.unavailable`, `code_deps.unavailable`, `scan.unavailable`, `scan.wrap_failed` | RPC and indexer failures |
| `backlog.unavailable` | Sampling failed, the worker set changed during a scan, or the sampling thread stopped |
| `worker.code_resolve_miss`, `process.resolve_miss`, `process.incompatible_state` | State and code resolution |
| `ssri.new_context_failed`, `ssri.batch_failed`, `ssri.batch_invalid`, `ssri.context_too_large` | SSRI setup |
| `ssri.handle_failed`, `ssri.handle_skipped`, `ssri.handle_all_skipped`, `assemble.none` | Chunk processing and empty assembly |
| `assemble.batch_failed`, `assemble.invalid`, `assemble.process_unfunded`, `process.unhealthy` | Assembly, funding and quarantine |
| `submit.ok`, `pending.admission_unconfirmed`, `pending.committed`, `pending.settled` | Submission and confirmation |
| `pending.status`, `pending.noncanonical`, `pending.block_lookup`, `pending.tip_rewind`, `pending.commit_above_tip`, `pending.dropped`, `pending.reorg`, `reorg.tip_rewind` | Pending transaction reconciliation |

For rejected transactions and conflicts, inspect the worker's `last_error`
and counters. The current worker delegates refund construction to
`Process.assemble`. Legacy filter refund events are retired.
