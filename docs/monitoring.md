# Grafana and Prometheus for CID Backend

Use this [dashboard](../monitoring/grafana/cid-backend.json) and
[alert rules](../monitoring/prometheus/cid-backend.rules.yml) with a daemon
that exposes the [operational metrics](observability.md#prometheus).
The examples assume the daemon, Prometheus and Grafana share a host and
network namespace. The dashboard reads the daemon series directly and works
without recording rules. The alerts need both recording rules in the same file.

## 1. Check the exporter

Set `health_bind = "127.0.0.1:9100"` in the existing `[observe]` section
before starting the daemon. Keep the registry API separate. If another exporter
uses 9100, change the port in both the daemon and the scrape target.

```sh
curl -fsS http://127.0.0.1:9100/metrics | grep -E '^cid_backend_(ready|tick_stale|backlog_available) '
curl -fsS http://127.0.0.1:9100/stats | jq '{ready, stale, not_ready_reason, intentions_backlog}'
```

Expect three gauges. A value of 0 still proves the exporter returned that
metric. Optional `promtool check metrics` linting also checks naming and
documentation. The existing millisecond suffixes and missing HELP lines
produce lint findings even on a successful scrape. Verify ingestion with
the Prometheus target health and queries below.

The monitoring listener has no authentication. Keep it on loopback or a
restricted network. In a container, loopback refers to that container's
network namespace. Use a shared network namespace or a private address
reachable by the scraper. Apply the same principle to Grafana's Prometheus
URL. Scrape only `/metrics`. A healthy scrape can report an unready daemon.

## 2. Start scraping

For a standalone trial, run these commands from the repository root.
Replace the sample target if necessary. Use a dedicated data directory.

```sh
promtool check config monitoring/prometheus/prometheus.yml
prometheus --config.file=monitoring/prometheus/prometheus.yml \
  --storage.tsdb.path="$(mktemp -d)" --web.listen-address=127.0.0.1:9090
```

For existing deployments, merge the job from
[prometheus.yml](../monitoring/prometheus/prometheus.yml) into
`scrape_configs`. Keep the job name `cid-backend`, set its scrape interval
to 15s and give each daemon a unique `instance` within the job. Add the
rule file to `rule_files` using a path relative to the active configuration
or an absolute path. Load only `cid-backend.rules.yml`. The adjacent test
file contains simulated series. Check the active configuration with
`promtool check config` before applying a reload via the service manager.

After two scrapes, check [Targets](http://127.0.0.1:9090/targets) and
[Rules](http://127.0.0.1:9090/rules). Expect one target per daemon, 15 alerts
and two recording rules. In the query UI compare these instant vectors.

```promql
up{job="cid-backend"}
```

```promql
cid_backend_ready{job="cid-backend"}
```

The first should read 1 for every reachable daemon. The second becomes
1 after a successful tick with at least one registered, healthy worker.

## 3. Load the dashboard

**Manual import.** Add or select a Prometheus data source with the server
URL `http://127.0.0.1:9090` and a 15s scrape interval. In Grafana import
[the dashboard JSON](../monitoring/grafana/cid-backend.json). Select the
correct **Prometheus** data source, **Instance** and **Process** in the
dashboard header. The UID is `cid-backend-ops`. Check for an existing
dashboard with that UID before importing.

**File provisioning.** For a standalone Grafana installation use the
[provisioning directory](../monitoring/grafana/provisioning). The paths
below must be readable from the Grafana server. Run from the repository root
and supply these environment variables to the Grafana process before startup.

```sh
export CID_PROMETHEUS_URL=http://127.0.0.1:9090
export CID_DASHBOARDS_PATH="$PWD/monitoring/grafana"
export GF_PATHS_PROVISIONING="$CID_DASHBOARDS_PATH/provisioning"
```

For a managed installation, copy only the required provider YAML files
into its existing provisioning tree and set the two `CID_*` variables.
Omit the data source YAML when reusing a data source. Keep the dashboard
directory dedicated to CID dashboard JSON. Verify **CID → CID Backend ·
Operations** appears after startup. File provisioning treats JSON as the
source of truth. Edit the file to retain changes.

### Reading the panels

- The six summary values and **Instance** rows cover the entire selected
  daemon. The **Process** selector narrows worker panels. Short labels show
  the first eight and last six hex digits. Use the full hash from the selector
  or `/stats` when investigating.
- Check scrape status, readiness and the loop independently. The timeline
  marks unchecked workers in gray and leaves a gap during a loop stall.
  A backlog of zero is a valid sample.
  With no sample, check the availability panel before investigating load.
- Compare rolling RPC error ratios and p95s with method volume. An idle
  endpoint has no meaningful ratio. Rates require at least two samples.
  The alert thresholds use minimum traffic gates even when a chart shows
  a spike at lower volume.
- Compare pending age with first inclusion and settlement. The latter two
  include only observed events. Counters reset on restart and per-Process
  history can reset after removal. Rolling counts use `increase` and can
  be fractional.

## 4. Route and tune alerts

The sample evaluates alerts locally. To deliver notifications, merge the
following into the Prometheus configuration and substitute your existing
Alertmanager address. Configure its receivers and routes according to
your escalation policy.

```yaml
alerting:
  alertmanagers:
    - static_configs:
        - targets: ['127.0.0.1:9093']
```

Group notifications by `job`, `instance` and `alertname` to keep failures
from different daemons distinct. Route `severity=critical` to on-call and
`severity=warning` to triage. Confirm firing and resolved notifications
through a test receiver in an isolated environment. Do not stop a production
daemon to test delivery.

The thresholds below are starting values. Size pending and settlement
budgets for block time, configured depth and polling delay. Tune backlog
against normal per-Process throughput and RPC error limits against expected
fallback traffic. Keep rule tests, descriptions and dashboard reference
lines in sync. Allow for the query window, the `for` duration and the 15s
evaluation interval when checking an alert.

## 5. Validate changes

From the repository root with Python 3 and `promtool` on PATH, run

```sh
python3 scripts/check-monitoring.py
cargo test --locked -p cid-backend-daemon --lib dashboard_and_prometheus_rules
```

The first command checks the scrape config, runs the
[alert scenarios](../monitoring/prometheus/cid-backend.rules.test.yml),
parses panel PromQL after variable substitution and verifies runbook anchors.
The second compares referenced metric names with the daemon's exported
families. Neither command needs a live chain. Before rollout, confirm both
the all-workers view and a single Process against a staging target. To roll
back, restore the previous dashboard and scrape/rule files, recheck the
configuration and reload Prometheus. Confirm targets and rules again.

## Alert runbook

Match the firing [rule](../monitoring/prometheus/cid-backend.rules.yml) to
its `instance` and, when present, `process_type_hash`. The default setup sends no
external notifications. Check the Prometheus Alerts page until you have
configured and tested a receiver.

On the daemon host, inspect the latest tick and the affected worker.

```sh
base=http://127.0.0.1:9100
curl -fsS "$base/stats" | jq '{ticks, last_tick_at, stale, not_ready_reason, last_error}'
curl -fsS "$base/stats" | jq '.processes[] | {process_type_hash, status, last_error, pending_in_flight}'
```

Save the snapshot, transaction hashes and logs before intervention. A
restart preserves registrations but loses pending transactions, occupancy,
scan cursors, rejection history and counters. Avoid restarting, manually
resending transactions or deleting registrations as a first response.
Verify recovery on the same instance and confirm the alert clears. A stale
loop suppresses readiness, Process, transaction, backlog and SSRI alerts.
RPC monitoring continues while scrapes succeed.

### Scrape failures

- **CIDBackendScrapeDown** fires after `up{job="cid-backend"} == 0` for
  1 minute. Check the scrape error under Prometheus Targets. Run
  `curl -fsS "$base/metrics"` locally, then check reachability from
  Prometheus. Verify the target returns to `up=1`.
- **CIDBackendJobMissing** fires after 1 minute without any `up` series
  for the job. Check the loaded configuration and target discovery.
  Verify all expected instances appear under `cid-backend`.
- **CIDBackendMetricsMissing** fires after 2 minutes of successful scrapes
  missing any of `cid_backend_tick_stale`, `cid_backend_ready` or
  `cid_backend_backlog_available`. Check the target port, daemon version
  and metric filters. Verify all three gauges appear in Prometheus.

### Loop and readiness

- **CIDBackendLoopStalled** fires when `cid_backend_tick_stale` stays 1
  for 30 seconds beyond the tick deadline. Find the last `tick.start`
  without a matching `tick.end`. Check slow RPC calls and blocked workers.
  Verify `ticks` advances and `/healthz` returns 200.
- **CIDBackendNotReady** fires after 2 minutes of failed readiness with
  an active loop, even if the failing Process changes between ticks.
  Follow `not_ready_reason` in `/stats`.
  Check tip and code dependency lookups or compare the expected registrations
  with `GET /v1/processes` on the registry API. Verify `/readyz` returns 200.

### Process health

**CIDBackendProcessUnhealthy** fires when the same worker reports
`checked=1` and `healthy=0` for 2 minutes. A failed tip lookup can leave
every worker unchecked. In that case only the instance readiness alert
fires for health. For a sustained worker failure both alerts can fire.
Group these notifications by `job` and `instance` in Alertmanager.

If a deleted Process still appears in `/stats`, check `pending_in_flight`.
The worker stops taking new work while it waits for pending transactions.
A registry change that cancels a batch before submission appears as
`updating` and does not trigger a Process failure alert on its own.
`pending_unavailable` remains eligible for this alert. Check the pending
transaction RPCs and verify that the worker disappears after the queue drains.

For active workers, match `process_type_hash` to the registry's
`identity_type_hash`. Check the [worker status](observability.md#json-snapshot)
and live state and code cells. For exit 37 inspect fee headroom. For exit
41 check the quarantined pair's lock arguments and CID binding. Verify
the same worker becomes healthy and `last_success_at` advances.

### RPC quality

Both rules evaluate each instance and endpoint over 5 minutes with at
least 20 requests. Break down the affected endpoint by `method`.

- **CIDBackendRPCHighErrorRate** fires above 10% errors for 2 minutes.
  Compare read failures with transaction rejections. A failed
  `test_tx_pool_accept` followed by a successful `estimate_cycles` counts
  as one error in two requests. Verify the rolling error rate falls to
  10% or below under traffic.
- **CIDBackendRPCSlow** fires when p95 exceeds 2.5 seconds for 3 minutes.
  Check node load, Indexer pagination and network latency. Verify p95
  returns to 2.5 seconds or less with comparable volume.

### Transaction confirmation

- **CIDBackendPendingTooOld** fires when a Process's oldest pending send
  exceeds 600 seconds for 2 minutes. Follow the hash from `submit.ok` or
  the debug event `pending.admission_unconfirmed` through node status and canonical block
  checks. Verify the transaction settles or its drop is reconciled and
  the pending age falls.
- **CIDBackendConfirmationSlow** fires when the 30-minute p95 exceeds
  600 seconds for 5 minutes with at least 10 settlements. Compare block
  production, polling and [confirmation depth](confirmation.md#confirmation-depth).
  Check `pending.settled` and verify p95 recovers with new settlements.
  This histogram excludes outstanding sends.

### Intention backlog

- **CIDBackendBacklogHigh** fires above 100 live Intentions per Process
  for 10 minutes. Compare incoming work with submissions, skips and
  pending occupancy. Verify fresh samples fall to 100 or below.
- **CIDBackendBacklogUnavailable** fires after 5 minutes without a valid
  sample while workers are registered. Check `backlog.unavailable`,
  registry changes and [scan limits](observability.md#intention-backlog).
  A missing sample means the count is unknown. Verify
  `cid_backend_backlog_available` returns to 1 and `backlog_sampled_at` advances.

### SSRI failures

**CIDBackendSSRIErrorBurst** fires when a Process accumulates at least
5 failures in a rolling 5-minute window for 2 minutes. The alert and
dashboard use `cid_backend_process_ssri_failures_total`, which exposes
zero on healthy workers before the first failure. As with any increase,
events before the first scrape of a new worker need log verification.
Inspect `cid_backend_process_ssri_errors_total` by `stage` and `reason`,
then compare logs with the deployed Process binary and batch plan.
Verify the worker completes fresh ticks without further increases.

### Transaction loss

- **CIDBackendTransactionsDropped** fires when the 10-minute count of
  drops before observed inclusion stays at 3 or more for 1 minute.
  Look up `pending.dropped` hashes and inspect pool policy
  and input liveness. Verify eligible inputs progress on subsequent ticks
  and drops stop increasing.
- **CIDBackendTransactionsReorged** fires when the 10-minute count of
  newly observed losses after inclusion stays positive for 30 seconds.
  Correlate `pending.reorg` with tip rewinds and canonical hashes. Verify
  chain agreement and renewed settlement at the configured depth.
