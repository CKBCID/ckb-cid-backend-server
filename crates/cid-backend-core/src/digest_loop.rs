use crate::code_deps::{resolve_execution_cell_deps, resolve_type_id_code_cell, CodeDepError};
use crate::fee::{CidLockIdentity, RefundPolicy};
use crate::host_query::HostQueryRpc;
use crate::process::{ProcessEntry, ProcessResolver, ResolvedProcess};
use crate::process_batch::{BatchOutcome, BatchReportDelta};
use crate::process_busy::ProcessBusyMap;
use crate::rpc::{out_point_key, Rpc, RpcError, TxStatus};
use crate::scan::{scan_intentions_for_process, ScannedIntention};
use crate::ssri::{validate_batch_plan, SsriFailures, SsriHost, SsriStage};
use crate::submit::{execution_code_key, SubmitState};
use crate::type_id::TypeIdCodeDep;
use crate::worker_commands::BatchCancellation;
pub use crate::worker_commands::{WorkerCommand, WorkerCommands};
use crate::workers::{WorkerPool, WorkerRemoveError};
use cid_intention_filter::BatchPlan;
use ckb_types::core::ScriptHashType;
use ckb_types::packed::{Byte32, CellDep};
use ckb_types::prelude::*;
use std::collections::{BTreeMap, HashSet};
use std::fmt::Write as _;
use std::sync::Arc;
use std::time::{Duration, Instant};

const LOG_TARGET: &str = "cid_backend";
/// Default max molecule size for guest-assembled execution txs (512 KiB).
pub const DEFAULT_MAX_ASSEMBLED_TX_BYTES: usize = 512 * 1024;

fn hex_pref(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(2 + bytes.len() * 2);
    s.push_str("0x");
    for b in bytes {
        let _ = write!(&mut s, "{b:02x}");
    }
    s
}

pub struct LoopConfig {
    /// Primary CID lock scan `code_hash`. From daemon Type-ID config this is
    /// the derived TYPE_ID type-script hash paired with [`ScriptHashType::Type`].
    pub cid_code_hash: [u8; 32],
    pub hash_type: ScriptHashType,
    pub poll_interval: Duration,
    /// Static CellDeps (extras / local fixtures). Always merged after Type-ID
    /// resolution. Not used for Type-ID code discovery.
    pub extra_cell_deps: Vec<CellDep>,
    /// Type-ID identities for CID lock / Process code (and optional Process
    /// lock) cells. Resolved every tick; empty keeps legacy static-only deps.
    pub type_id_code_deps: Vec<TypeIdCodeDep>,
    /// Blocks that must exist on top of a committed execution tx before
    /// occupancy is released. `1` settles on first sight of Committed at the
    /// tip. Daemon default is [`DEFAULT_CONFIRMATION_DEPTH`].
    pub confirmation_depth: u64,
    pub extra_scan_locks: Vec<CidLockIdentity>,
    pub refund_policy: RefundPolicy,
    /// Max molecule bytes for `Process.assemble` passthrough txs.
    pub max_assembled_tx_bytes: usize,
}

impl LoopConfig {
    /// Scan the primary lock and explicitly configured legacy identities.
    pub fn scan_lock_identities(&self) -> Vec<CidLockIdentity> {
        let mut locks = vec![CidLockIdentity::new(self.cid_code_hash, self.hash_type)];
        for lock in &self.extra_scan_locks {
            if !locks.contains(lock) {
                locks.push(*lock);
            }
        }
        locks
    }
}

/// Conservative default: 24 CKB blocks (~3 minutes at ~8s). Overridable via
/// `CID_CONFIRMATION_DEPTH`. Tests typically use `1`.
pub const DEFAULT_CONFIRMATION_DEPTH: u64 = 24;

/// Slim loop snapshot for observability / tests.
#[derive(Clone, Debug, Default)]
pub struct LoopState {
    pub last_tip: Option<u64>,
    pub tick_cell_deps: Vec<CellDep>,
    pub execution_code_key: Vec<u8>,
    /// When exactly one Process worker is configured, exposes its submit state.
    pub submit: Option<SubmitState>,
}

/// Result for one worker on the current tick. A missing check never implies success.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ProcessStatus {
    #[default]
    NotChecked,
    /// The health listener invalidated the previous healthy snapshot.
    Stale,
    Healthy,
    Updating,
    ResolveFailed,
    Quarantined,
    Unfunded,
    SsriFailed,
    ScanFailed,
    BatchFailed,
    PendingUnavailable,
    WorkerUnavailable,
}

/// Events from this tick only. Latencies follow one send attempt through
/// repeated polls, with a separate sample for the first inclusion and settlement.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TransactionReport {
    pub commit_times: Vec<Duration>,
    pub confirmation_times: Vec<Duration>,
    pub dropped: usize,
    pub reorged: usize,
    pub rejected: usize,
    pub policy_rejected: usize,
    pub ambiguous: usize,
    pub confirming: usize,
    pub oldest_pending: Option<Instant>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ProcessReport {
    pub transactions: TransactionReport,
    pub ssri_failures: SsriFailures,
    pub status: ProcessStatus,
    pub scanned: usize,
    pub skipped: usize,
    pub submitted: usize,
    pub conflicts: usize,
    pub pending_in_flight: usize,
    pub last_error: Option<String>,
}

impl ProcessReport {
    fn fail(&mut self, status: ProcessStatus, error: impl Into<String>) {
        self.status = status;
        self.last_error = Some(error.into());
    }

    fn mark_updating(&mut self) {
        // A registry change stops new work but must not mask a pending check failure.
        if matches!(
            self.status,
            ProcessStatus::NotChecked | ProcessStatus::Healthy
        ) {
            self.status = ProcessStatus::Updating;
        }
    }

    fn apply_batch(&mut self, outcome: BatchOutcome, delta: BatchReportDelta) {
        self.submitted += delta.submitted;
        self.skipped += delta.skipped;
        self.conflicts += delta.conflicts;
        self.transactions.rejected += delta.rejected;
        self.transactions.policy_rejected += delta.policy_rejected;
        self.transactions.ambiguous += delta.ambiguous;
        self.ssri_failures.merge(&delta.ssri_failures);
        if outcome == BatchOutcome::CancelledForUpdate {
            self.mark_updating();
            if self.last_error.is_none() {
                self.last_error = delta.last_error;
            }
            return;
        }
        if let Some(error) = delta.last_error {
            // A conflict or an isolated skipped chunk can coexist with a working Process.
            if delta.conflicts > 0 || delta.submitted > 0 || outcome == BatchOutcome::SkippedNone {
                self.last_error.get_or_insert(error);
                return;
            }
            let status = match outcome {
                BatchOutcome::Quarantined => ProcessStatus::Quarantined,
                BatchOutcome::Unfunded => ProcessStatus::Unfunded,
                BatchOutcome::SsriFailed => ProcessStatus::SsriFailed,
                _ => ProcessStatus::BatchFailed,
            };
            self.fail(status, error);
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TickReport {
    pub scanned: usize,
    pub skipped: usize,
    pub submitted: usize,
    pub conflicts: usize,
    /// Scan infrastructure succeeded. Readiness also requires healthy workers.
    pub scan_ok: bool,
    /// One diagnostic for this tick, prioritizing global and unhealthy worker errors.
    pub last_error: Option<String>,
    /// Assembly windows dispatched this tick.
    pub isolate_windows: usize,
    /// All workers after applying queued registration changes, keyed by Process identity.
    pub processes: BTreeMap<[u8; 32], ProcessReport>,
}

pub trait Clock {
    fn sleep(&self, duration: Duration);
}

pub struct NopClock;

impl Clock for NopClock {
    fn sleep(&self, _duration: Duration) {}
}

pub struct RealClock;

impl Clock for RealClock {
    fn sleep(&self, duration: Duration) {
        std::thread::sleep(duration);
    }
}

pub struct DigestLoop<R, C, S>
where
    R: Rpc + HostQueryRpc + Send + Sync + 'static,
    C: Clock,
    S: SsriHost + Send + Sync + 'static,
{
    rpc: Arc<R>,
    clock: C,
    ssri: Arc<S>,
    config: LoopConfig,
    workers: WorkerPool<R, S>,
    /// Optional shared command queue for live registry API updates.
    worker_cmds: Option<Arc<WorkerCommands>>,
    /// Optional shared pending map for registry API code-rebind checks (P1-6).
    busy: Option<ProcessBusyMap>,
    last_tip: Option<u64>,
    /// Varies probe order for large candidate sets independently of search results.
    scan_number: u64,
    /// Indexer membership from the previous scan, used only to spot arrivals.
    previous_live_keys: HashSet<Vec<u8>>,
    tick_cell_deps: Vec<CellDep>,
    tick_cid_locks: Arc<[CidLockIdentity]>,
    execution_code_key: Vec<u8>,
}

impl<R, C, S> DigestLoop<R, C, S>
where
    R: Rpc + HostQueryRpc + Send + Sync + 'static,
    C: Clock,
    S: SsriHost + Send + Sync + 'static,
{
    pub fn new(rpc: R, clock: C, ssri: S, config: LoopConfig) -> Self {
        let rpc = Arc::new(rpc);
        let ssri = Arc::new(ssri);
        let workers = WorkerPool::new(rpc.clone(), ssri.clone());
        Self::with_workers(rpc, clock, ssri, config, workers, None)
    }

    pub fn with_workers(
        rpc: Arc<R>,
        clock: C,
        ssri: Arc<S>,
        config: LoopConfig,
        workers: WorkerPool<R, S>,
        worker_cmds: Option<Arc<WorkerCommands>>,
    ) -> Self {
        Self {
            rpc,
            clock,
            ssri,
            config,
            workers,
            worker_cmds,
            busy: None,
            last_tip: None,
            scan_number: 0,
            previous_live_keys: HashSet::new(),
            tick_cell_deps: Vec::new(),
            tick_cid_locks: Arc::from([]),
            execution_code_key: Vec::new(),
        }
    }

    pub fn with_workers_owned(
        rpc: R,
        clock: C,
        ssri: S,
        config: LoopConfig,
        workers: WorkerPool<R, S>,
        worker_cmds: Option<Arc<WorkerCommands>>,
    ) -> Self {
        let rpc = Arc::new(rpc);
        let ssri = Arc::new(ssri);
        Self::with_workers(rpc, clock, ssri, config, workers, worker_cmds)
    }

    pub fn with_busy_map(mut self, busy: ProcessBusyMap) -> Self {
        self.busy = Some(busy);
        self
    }

    /// Seed one worker from `resolver` (tests / local fixtures).
    pub fn new_with_resolver(
        rpc: R,
        clock: C,
        ssri: S,
        config: LoopConfig,
        resolver: ProcessResolver,
    ) -> Self {
        let entry = resolver.entry().clone();
        let hash = entry.identity_type_hash;
        let rpc = Arc::new(rpc);
        let ssri = Arc::new(ssri);
        let pool = WorkerPool::from_entries(vec![entry], rpc.clone(), ssri.clone());
        if let Some(w) = pool.get(&hash) {
            w.with_state_mut(|state| state.resolver = resolver);
        }
        Self::with_workers(rpc, clock, ssri, config, pool, None)
    }

    pub fn rpc(&self) -> &R {
        self.rpc.as_ref()
    }

    pub fn ssri(&self) -> &S {
        self.ssri.as_ref()
    }

    pub fn workers(&self) -> &WorkerPool<R, S> {
        &self.workers
    }

    pub fn workers_mut(&mut self) -> &mut WorkerPool<R, S> {
        &mut self.workers
    }

    pub fn worker_cmds(&self) -> Option<Arc<WorkerCommands>> {
        self.worker_cmds.clone()
    }

    /// Register (or update) a Process worker immediately.
    pub fn register_process(&mut self, entry: ProcessEntry) -> bool {
        match self.workers.register(entry) {
            Ok(created) => {
                tracing::info!(
                    target: LOG_TARGET,
                    event = if created {
                        "process.registered"
                    } else {
                        "process.updated"
                    },
                );
                created
            }
            Err(e) => {
                tracing::warn!(
                    target: LOG_TARGET,
                    event = "process.register_refused",
                    error = ?e,
                );
                false
            }
        }
    }

    /// Remove a Process worker when idle.
    pub fn unregister_process(&mut self, hash: &[u8; 32]) -> Result<bool, WorkerRemoveError> {
        let removed = self.workers.try_remove(hash)?;
        if removed {
            tracing::info!(
                target: LOG_TARGET,
                event = "process.disabled",
                process_type_hash = %hex_pref(hash),
            );
        }
        Ok(removed)
    }

    fn drain_worker_commands(&mut self) {
        let Some(cmds) = &self.worker_cmds else {
            return;
        };
        // Fail closed on poisoned queue (P2-10).
        let Some(mut batch) = cmds.drain() else {
            tracing::error!(target: LOG_TARGET, event = "worker_cmds.poisoned");
            return;
        };
        // Only the latest registry request for an identity represents desired state.
        let mut seen = HashSet::new();
        batch.reverse();
        batch.retain(|cmd| seen.insert(cmd.identity()));
        let mut requeue = Vec::new();
        for cmd in batch.into_iter().rev() {
            match cmd {
                WorkerCommand::Register(entry) => {
                    let hash = entry.identity_type_hash;
                    match self.workers.register(entry.clone()) {
                        Ok(_) => {
                            tracing::info!(
                                target: LOG_TARGET,
                                event = "process.registered",
                            );
                            requeue.retain(|c| {
                                !matches!(c, WorkerCommand::Delete { hash: h, .. } if *h == hash)
                            });
                        }
                        Err(e) => {
                            tracing::warn!(
                                target: LOG_TARGET,
                                event = "process.register_deferred",
                                error = ?e,
                            );
                            requeue.push(WorkerCommand::Register(entry));
                        }
                    }
                }
                WorkerCommand::Delete { hash, generation } => {
                    if let Some(want) = generation {
                        if self.workers.generation(&hash) != Some(want) {
                            tracing::info!(
                                target: LOG_TARGET,
                                event = "process.delete_stale",
                                process_type_hash = %hex_pref(&hash),
                            );
                            continue;
                        }
                    }
                    match self.workers.try_remove(&hash) {
                        Ok(true) => {
                            tracing::info!(
                                target: LOG_TARGET,
                                event = "process.disabled",
                                process_type_hash = %hex_pref(&hash),
                            );
                        }
                        Ok(false) => {}
                        Err(WorkerRemoveError::InFlight) => {
                            let gen = generation.or_else(|| self.workers.generation(&hash));
                            requeue.push(WorkerCommand::Delete {
                                hash,
                                generation: gen,
                            });
                            tracing::info!(
                                target: LOG_TARGET,
                                event = "process.delete_deferred",
                                process_type_hash = %hex_pref(&hash),
                            );
                        }
                    }
                }
            }
        }
        if !requeue.is_empty() {
            cmds.requeue(requeue);
        }
    }

    fn sync_pending_processes(&self) {
        if self.busy.is_none() && self.worker_cmds.is_none() {
            return;
        }
        let pending = self.workers.pending_hashes();
        if let Some(commands) = &self.worker_cmds {
            commands.set_pending(&pending);
        }
        if let Some(busy) = &self.busy {
            busy.set_pending(pending);
        }
    }

    pub fn state(&self) -> LoopState {
        let hashes = self.workers.hashes();
        let submit = if hashes.len() == 1 {
            self.workers
                .get(&hashes[0])
                .map(|w| w.with_state(|s| s.submit.clone()))
        } else {
            None
        };
        LoopState {
            last_tip: self.last_tip,
            tick_cell_deps: self.tick_cell_deps.clone(),
            execution_code_key: self.execution_code_key.clone(),
            submit,
        }
    }

    pub fn config(&self) -> &LoopConfig {
        &self.config
    }

    pub fn config_mut(&mut self) -> &mut LoopConfig {
        &mut self.config
    }

    pub fn run(&mut self) {
        loop {
            let _ = self.tick();
            self.clock.sleep(self.config.poll_interval);
        }
    }

    pub fn tick(&mut self) -> TickReport {
        tracing::info!(target: LOG_TARGET, event = "tick.start");
        self.drain_worker_commands();
        let mut report = TickReport::default();
        for hash in self.workers.hashes() {
            report.processes.insert(hash, ProcessReport::default());
        }
        self.tick_inner(&mut report);
        // Publish one complete snapshot, including occupancy on early RPC failure.
        for (hash, process) in &mut report.processes {
            if let Some(worker) = self.workers.get(hash) {
                worker.with_state(|state| {
                    let pending = &state.submit.pending;
                    process.pending_in_flight = pending.len();
                    process.transactions.oldest_pending =
                        pending.values().map(|tx| tx.submitted_at).min();
                    process.transactions.confirming =
                        pending.values().filter(|tx| tx.currently_committed).count();
                });
                if !worker.is_running() {
                    process.fail(ProcessStatus::WorkerUnavailable, "worker thread exited");
                }
            }
            report.scanned += process.scanned;
            report.skipped += process.skipped;
            report.submitted += process.submitted;
            report.conflicts += process.conflicts;
        }
        if report.last_error.is_none() {
            report.last_error = report
                .processes
                .values()
                .filter(|p| p.last_error.is_some())
                .min_by_key(|p| p.status == ProcessStatus::Healthy)
                .and_then(|p| p.last_error.clone());
        }
        tracing::info!(
            target: LOG_TARGET,
            event = "tick.end",
            scanned = report.scanned,
            skipped = report.skipped,
            submitted = report.submitted,
            conflicts = report.conflicts,
            scan_ok = report.scan_ok,
            processes = report.processes.len(),
            unhealthy = report.processes.values().filter(|p| p.status != ProcessStatus::Healthy).count(),
            isolate_windows = report.isolate_windows,
        );
        report
    }

    fn skip_for_update(&self, hash: [u8; 32], current: &mut ProcessReport) -> bool {
        let Some(commands) = &self.worker_cmds else {
            return false;
        };
        match commands.ensure_current(hash) {
            Ok(()) => return false,
            Err(BatchCancellation::RegistryUpdate) => current.mark_updating(),
            Err(BatchCancellation::WorkerError(error)) => {
                current.fail(ProcessStatus::WorkerUnavailable, error);
            }
        }
        true
    }

    fn tick_inner(&mut self, report: &mut TickReport) {
        let Some(tip) = self.refresh_tip() else {
            // Tip/RPC unavailable — fail closed for readiness even with no workers.
            report.scan_ok = false;
            report.last_error = Some("tip unavailable".into());
            return;
        };
        self.reconcile_pending(tip, report);
        self.sync_pending_processes();

        let resolved = match self.refresh_cell_deps() {
            Ok(deps) => deps,
            Err(e) => {
                tracing::warn!(
                    target: LOG_TARGET,
                    event = "code_deps.unavailable",
                    error = %e,
                );
                report.scan_ok = false;
                report.last_error = Some(format!("code deps: {e}"));
                self.clear_worker_tick_code();
                self.tick_cell_deps.clear();
                return;
            }
        };
        let code_key = execution_code_key(&resolved.type_id_outpoints);
        if code_key != self.execution_code_key {
            if !self.execution_code_key.is_empty() || !code_key.is_empty() {
                self.workers.for_each_mut(|w| {
                    w.with_state_mut(|state| state.clear_execution_rejections());
                });
            }
            self.execution_code_key = code_key;
        }
        self.tick_cell_deps = resolved.cell_deps;
        self.refresh_worker_process_code();

        let mut cid_locks = self.config.scan_lock_identities();
        if let Some(hash) = resolved.cid_lock_data_hash {
            cid_locks.extend(
                [
                    ScriptHashType::Data,
                    ScriptHashType::Data1,
                    ScriptHashType::Data2,
                ]
                .map(|hash_type| CidLockIdentity::new(hash, hash_type)),
            );
        }
        self.tick_cid_locks = cid_locks.into();

        // Engine tick: one Process at a time — new_context → batch → scan → handle → assemble.
        report.scan_ok = true;
        for (&hash, current) in &mut report.processes {
            if self.skip_for_update(hash, current) {
                continue;
            }
            let Some(worker) = self.workers.get(&hash) else {
                continue;
            };
            if worker.batch_outstanding() {
                continue;
            }
            let cid = CidLockIdentity::new(self.config.cid_code_hash, self.config.hash_type);
            let process = match worker
                .with_state_mut(|state| state.resolver.resolve(self.rpc.as_ref(), &hash, cid))
            {
                Ok(Some(process)) => process,
                Err(RpcError::Unavailable(error)) => {
                    tracing::warn!(target: LOG_TARGET, event = "process.resolve_miss",
                        process_type_hash = %hex_pref(&hash), %error);
                    report.scan_ok = false;
                    current.fail(
                        ProcessStatus::ResolveFailed,
                        format!("Process resolution unavailable: {error}"),
                    );
                    continue;
                }
                result => {
                    tracing::warn!(target: LOG_TARGET, event = "process.resolve_miss",
                        process_type_hash = %hex_pref(&hash), error = ?result.as_ref().err());
                    let reason = match result {
                        Err(error) => format!("Process resolution: {error}"),
                        _ => "no usable live Process state or code".into(),
                    };
                    current.fail(ProcessStatus::ResolveFailed, reason);
                    continue;
                }
            };
            if worker.with_state(|state| state.is_process_quarantined(&process)) {
                current.fail(ProcessStatus::Quarantined, "Process quarantined (exit 41)");
                continue;
            }
            if worker.with_state(|state| state.is_process_unfunded(&process)) {
                current.fail(
                    ProcessStatus::Unfunded,
                    "Process has no fee headroom (exit 37)",
                );
                continue;
            }

            let context = match self.ssri.new_context(&process.binary) {
                Ok(ctx) => ctx,
                Err(error) => {
                    current.ssri_failures.record(SsriStage::NewContext, &error);
                    tracing::warn!(target: LOG_TARGET, event = "ssri.new_context_failed",
                        process_type_hash = %hex_pref(&hash), %error);
                    current.fail(
                        ProcessStatus::SsriFailed,
                        format!("Process.new_context: {error}"),
                    );
                    continue;
                }
            };
            let plan = match self.ssri.get_batch_plan(&process.binary) {
                Ok(plan) => plan,
                Err(error) => {
                    current.ssri_failures.record(SsriStage::Batch, &error);
                    tracing::warn!(target: LOG_TARGET, event = "ssri.batch_failed",
                        process_type_hash = %hex_pref(&hash), %error);
                    current.fail(ProcessStatus::SsriFailed, format!("Process.batch: {error}"));
                    continue;
                }
            };
            if let Err(error) = validate_batch_plan(&plan) {
                current.ssri_failures.record_invalid_plan();
                tracing::warn!(target: LOG_TARGET, event = "ssri.batch_invalid",
                    process_type_hash = %hex_pref(&hash), %error);
                current.fail(
                    ProcessStatus::SsriFailed,
                    format!("Process.batch invalid: {error}"),
                );
                continue;
            }

            let cursor = worker.with_state(|state| state.scan_cursor.clone());
            let mut feed = match scan_intentions_for_process(
                self.rpc.as_ref(),
                &self.config.cid_code_hash,
                self.config.hash_type,
                &hash,
                plan.order,
                &cursor,
                plan.max_intentions,
            ) {
                Ok(feed) => feed,
                Err(RpcError::Unavailable(m)) => {
                    tracing::warn!(target: LOG_TARGET, event = "scan.unavailable", error = %m);
                    current.fail(ProcessStatus::ScanFailed, format!("scan unavailable: {m}"));
                    report.scan_ok = false;
                    break;
                }
                Err(e) => {
                    tracing::warn!(target: LOG_TARGET, event = "scan.unavailable", error = %e);
                    current.fail(ProcessStatus::ScanFailed, format!("scan error: {e}"));
                    report.scan_ok = false;
                    break;
                }
            };

            // Open choice #1: wrap to start when exhausted and this window was empty.
            if feed.exhausted && feed.items.is_empty() && !cursor.is_empty() {
                feed = match scan_intentions_for_process(
                    self.rpc.as_ref(),
                    &self.config.cid_code_hash,
                    self.config.hash_type,
                    &hash,
                    plan.order,
                    &[],
                    plan.max_intentions,
                ) {
                    Ok(feed) => feed,
                    Err(e) => {
                        tracing::warn!(
                            target: LOG_TARGET,
                            event = "scan.wrap_failed",
                            error = %e,
                        );
                        current.fail(ProcessStatus::ScanFailed, format!("scan wrap: {e}"));
                        report.scan_ok = false;
                        continue;
                    }
                };
            }

            worker.with_state_mut(|state| {
                state.scan_cursor = feed.next_cursor.clone();
            });
            // A successful empty scan is healthy. Preserve reconciliation failures.
            if current.status == ProcessStatus::NotChecked {
                current.status = ProcessStatus::Healthy;
            }
            current.scanned += feed.items.len();

            let mut items = feed.items;
            items.retain(|item| {
                if !item.has_supported_user_lock() {
                    current.skipped += 1;
                    return false;
                }
                match item.belongs_to_process(&cid.code_hash, &process.type_hash) {
                    Ok(()) => true,
                    Err(_) => {
                        current.skipped += 1;
                        false
                    }
                }
            });
            worker.with_state(|state| {
                items.retain(|item| {
                    !state
                        .submit
                        .in_flight
                        .contains(&out_point_key(&item.out_point))
                });
            });

            // Keep lock-identical Intentions with different OutPoints. Same lock
            // may appear at most once as an input at settlement; discovery must
            // not drop duplicates (orderbook grill 2026-12-17).

            // Grill 8.8: nothing live to feed → end the round, no assemble.
            // The cursor already advanced (8.11).
            if items.is_empty() {
                tracing::debug!(
                    target: LOG_TARGET,
                    event = "tick.skip",
                    reason = "empty_window",
                    process_type_hash = %hex_pref(&hash),
                );
                continue;
            }
            report.isolate_windows += 1;
            self.dispatch_process_batch(hash, &process, items, plan, context, current);
        }

        self.wait_all_batches(report);

        self.tick_cell_deps.clear();
        self.clear_worker_tick_code();
        self.sync_pending_processes();
    }

    fn refresh_worker_process_code(&mut self) {
        let snapshots: Vec<([u8; 32], crate::type_id::TypeIdIdentity)> = self
            .workers
            .hashes()
            .into_iter()
            .filter_map(|h| {
                self.workers
                    .get(&h)
                    .map(|w| (h, w.with_state(|s| s.entry.code.clone())))
            })
            .collect();
        for (identity_hash, code) in snapshots {
            let spec = TypeIdCodeDep {
                label: format!("worker_code_{}", hex_pref(&identity_hash)),
                identity: code,
            };
            let code_cell = match resolve_type_id_code_cell(self.rpc.as_ref(), &spec) {
                Ok(r) => Some(r.cell),
                Err(e) => {
                    tracing::warn!(
                        target: LOG_TARGET,
                        event = "worker.code_resolve_miss",
                        process_type_hash = %hex_pref(&identity_hash),
                        error = %e,
                    );
                    None
                }
            };
            if let Some(w) = self.workers.get(&identity_hash) {
                w.with_state_mut(|state| state.refresh_process_code(code_cell.as_ref()));
            }
        }
    }

    fn clear_worker_tick_code(&mut self) {
        self.workers.for_each_mut(|w| {
            w.with_state_mut(|state| state.resolver.set_tick_process_code(None));
        });
    }

    fn refresh_cell_deps(&self) -> Result<crate::code_deps::ResolvedExecutionDeps, CodeDepError> {
        if self.config.type_id_code_deps.is_empty() {
            return Ok(crate::code_deps::ResolvedExecutionDeps {
                cell_deps: self.config.extra_cell_deps.clone(),
                process_code: None,
                cid_lock_data_hash: None,
                type_id_outpoints: Vec::new(),
            });
        }
        resolve_execution_cell_deps(
            self.rpc.as_ref(),
            &self.config.type_id_code_deps,
            &self.config.extra_cell_deps,
        )
    }

    fn refresh_tip(&mut self) -> Option<u64> {
        self.refresh_tip_only()
    }

    fn reconcile_pending(&mut self, start_tip: u64, report: &mut TickReport) {
        let depth = self.config.confirmation_depth.max(1);
        for (&process_hash, current) in &mut report.processes {
            let hashes: Vec<Vec<u8>> = self
                .workers
                .get(&process_hash)
                .map(|w| w.with_state(|s| s.submit.pending.keys().cloned().collect()))
                .unwrap_or_default();
            for hash_bytes in hashes {
                let tx_hash = match Byte32::from_slice(&hash_bytes) {
                    Ok(h) => h,
                    Err(_) => {
                        if let Some(worker) = self.workers.get(&process_hash) {
                            worker.with_state_mut(|state| {
                                state.submit.pending.remove(&hash_bytes);
                            });
                        }
                        continue;
                    }
                };
                let tx_hex = hex_pref(tx_hash.as_slice());
                let status = self.rpc.get_transaction_status(&tx_hash);
                if let Some(worker) = self.workers.get(&process_hash) {
                    worker.with_state_mut(|state| {
                        if let Some(pending) = state.submit.pending.get_mut(&hash_bytes) {
                            pending.currently_committed = false;
                            if let Ok(TxStatus::Committed { block_number, .. }) = status {
                                if !pending.seen_committed {
                                    pending.seen_committed = true;
                                    current
                                        .transactions
                                        .commit_times
                                        .push(pending.submitted_at.elapsed());
                                    tracing::info!(
                                        target: LOG_TARGET,
                                        event = "pending.committed",
                                        tx_hash = %tx_hex,
                                        block_number,
                                    );
                                }
                            }
                        }
                    });
                }
                match status {
                    Ok(TxStatus::Unknown | TxStatus::Rejected)
                        if self.workers.get(&process_hash).is_some_and(|worker| {
                            worker.with_state(|state| {
                                state
                                    .submit
                                    .pending
                                    .get(&hash_bytes)
                                    .and_then(|tx| tx.admission_deadline)
                                    .is_some_and(|deadline| Instant::now() < deadline)
                            })
                        }) =>
                    {
                        tracing::debug!(target: LOG_TARGET, event = "pending.admission_unconfirmed",
                            tx_hash = %tx_hex);
                    }
                    Ok(TxStatus::Unknown | TxStatus::Rejected | TxStatus::Dropped) => {
                        let Some(worker) = self.workers.get(&process_hash) else {
                            continue;
                        };
                        let seen_committed = worker.with_state(|state| {
                            state
                                .submit
                                .pending
                                .get(&hash_bytes)
                                .map(|p| p.seen_committed)
                                .unwrap_or(false)
                        });
                        if seen_committed {
                            current.transactions.reorged += 1;
                            tracing::info!(
                                target: LOG_TARGET,
                                event = "pending.reorg",
                                tx_hash = %tx_hex,
                            );
                        } else {
                            current.transactions.dropped += 1;
                            tracing::info!(
                                target: LOG_TARGET,
                                event = "pending.dropped",
                                tx_hash = %tx_hex,
                            );
                        }
                        worker.with_state_mut(|state| {
                            if let Some(p) = state.submit.pending.remove(&hash_bytes) {
                                for k in p.consumed {
                                    state.submit.in_flight.remove(&k);
                                }
                            }
                        });
                    }
                    Ok(TxStatus::Committed {
                        block_number,
                        block_hash,
                    }) => {
                        let Some(fresh_tip) = self.refresh_tip_only() else {
                            current
                                .fail(ProcessStatus::PendingUnavailable, "pending tip unavailable");
                            continue;
                        };
                        let Some(worker) = self.workers.get(&process_hash) else {
                            continue;
                        };
                        if fresh_tip < start_tip {
                            current.fail(
                                ProcessStatus::PendingUnavailable,
                                format!("pending tip rewound from {start_tip} to {fresh_tip}"),
                            );
                            tracing::warn!(
                                target: LOG_TARGET,
                                event = "pending.tip_rewind",
                                tx_hash = %tx_hex,
                                from = start_tip,
                                to = fresh_tip,
                                block_number,
                            );
                            continue;
                        }
                        if fresh_tip < block_number {
                            current.fail(
                                ProcessStatus::PendingUnavailable,
                                format!("pending commit at block {block_number} is above tip {fresh_tip}"),
                            );
                            tracing::warn!(
                                target: LOG_TARGET,
                                event = "pending.commit_above_tip",
                                tx_hash = %tx_hex,
                                block_number,
                                tip = fresh_tip,
                            );
                            continue;
                        }
                        match self.rpc.get_block_hash(block_number) {
                            Ok(Some(canonical_hash)) if canonical_hash == block_hash => {}
                            Ok(_) => {
                                current.fail(
                                    ProcessStatus::PendingUnavailable,
                                    "pending commit is not canonical",
                                );
                                tracing::warn!(target: LOG_TARGET, event = "pending.noncanonical",
                                    tx_hash = %tx_hex, block_number);
                                continue;
                            }
                            Err(error) => {
                                current.fail(
                                    ProcessStatus::PendingUnavailable,
                                    format!("pending block lookup: {error}"),
                                );
                                tracing::warn!(target: LOG_TARGET, event = "pending.block_lookup",
                                    tx_hash = %tx_hex, block_number, %error);
                                continue;
                            }
                        }
                        let confirmations = confirmation_count(fresh_tip, block_number);
                        worker.with_state_mut(|state| {
                            if confirmations >= depth {
                                // Keep consumed keys in `in_flight` after settle so an
                                // indexer-lagged live listing cannot re-submit the same
                                // cells in the same or later ticks. Drop/reorg paths
                                // (pending still present) clear in_flight; a deep reorg
                                // after settle is an open choice (see PR).
                                if let Some(pending) = state.submit.pending.remove(&hash_bytes) {
                                    current
                                        .transactions
                                        .confirmation_times
                                        .push(pending.submitted_at.elapsed());
                                }
                            } else if let Some(pending) = state.submit.pending.get_mut(&hash_bytes)
                            {
                                pending.currently_committed = true;
                                pending.admission_deadline = None;
                            }
                        });
                        if confirmations >= depth {
                            tracing::info!(
                                target: LOG_TARGET,
                                event = "pending.settled",
                                tx_hash = %tx_hex,
                                confirmations,
                                depth,
                            );
                        } else {
                            tracing::debug!(
                                target: LOG_TARGET,
                                event = "pending.confirming",
                                tx_hash = %tx_hex,
                                confirmations,
                                depth,
                                block_number,
                                tip = fresh_tip,
                            );
                        }
                    }
                    Ok(TxStatus::Pending) => {
                        if let Some(worker) = self.workers.get(&process_hash) {
                            worker.with_state_mut(|state| {
                                // refund priority removed
                                if let Some(pending) = state.submit.pending.get_mut(&hash_bytes) {
                                    pending.admission_deadline = None;
                                }
                            });
                        }
                    }
                    Err(e) => {
                        current.fail(
                            ProcessStatus::PendingUnavailable,
                            format!("pending status: {e}"),
                        );
                        tracing::warn!(
                            target: LOG_TARGET,
                            event = "pending.status",
                            error = %e,
                            tx_hash = %tx_hex,
                        );
                    }
                }
            }
        }
    }

    fn refresh_tip_only(&mut self) -> Option<u64> {
        match self.rpc.tip_block_number() {
            Ok(tip) => {
                if let Some(prev) = self.last_tip {
                    if tip < prev {
                        tracing::warn!(
                            target: LOG_TARGET,
                            event = "reorg.tip_rewind",
                            from = prev,
                            to = tip,
                        );
                    }
                }
                self.last_tip = Some(tip);
                Some(tip)
            }
            Err(e) => {
                tracing::warn!(
                    target: LOG_TARGET,
                    event = "tip.unavailable",
                    error = %e,
                );
                None
            }
        }
    }

    fn wait_all_batches(&mut self, report: &mut TickReport) {
        loop {
            let mut progressed = false;
            for (hash, current) in &mut report.processes {
                let Some(worker) = self.workers.get(hash) else {
                    continue;
                };
                if let Some(polled) = worker.try_poll_batch() {
                    current.apply_batch(polled.outcome, polled.delta);
                    progressed = true;
                }
            }
            if !progressed {
                if self
                    .workers
                    .hashes()
                    .iter()
                    .any(|h| self.workers.get(h).is_some_and(|w| w.batch_outstanding()))
                {
                    std::thread::sleep(Duration::from_millis(5));
                    continue;
                }
                break;
            }
        }
    }

    fn batch_code_key(&self, process: &ResolvedProcess) -> Vec<u8> {
        let mut key = self.execution_code_key.clone();
        if let Some(cell) = &process.code_cell {
            key.extend_from_slice(cell.out_point.as_slice());
        }
        key
    }

    fn dispatch_process_batch(
        &self,
        hash: [u8; 32],
        process: &ResolvedProcess,
        batch: Vec<ScannedIntention>,
        plan: BatchPlan,
        initial_context: Vec<u8>,
        current: &mut ProcessReport,
    ) {
        let Some(worker) = self.workers.get(&hash) else {
            current.fail(ProcessStatus::WorkerUnavailable, "worker missing");
            return;
        };
        if self.skip_for_update(hash, current) {
            return;
        }
        let max_size = if self.config.max_assembled_tx_bytes == 0 {
            DEFAULT_MAX_ASSEMBLED_TX_BYTES
        } else {
            self.config.max_assembled_tx_bytes
        };
        match worker.start_batch(
            process.clone(),
            batch,
            self.batch_code_key(process),
            self.tick_cell_deps.clone(),
            self.tick_cid_locks.clone(),
            max_size,
            plan,
            initial_context,
            self.worker_cmds.clone(),
        ) {
            Ok(()) => {}
            Err(crate::workers::StartBatchError::AlreadyOutstanding) => {
                current.fail(ProcessStatus::WorkerUnavailable, "worker batch outstanding");
            }
            Err(crate::workers::StartBatchError::WorkerDead) => {
                current.fail(
                    ProcessStatus::WorkerUnavailable,
                    "worker dead: RunBatch send failed",
                );
            }
        }
    }
}

pub(crate) fn confirmation_count(tip: u64, commit_block: u64) -> u64 {
    if tip < commit_block {
        0
    } else {
        tip - commit_block + 1
    }
}

#[cfg(test)]
mod confirmation_math {
    use super::confirmation_count;

    #[test]
    fn count_is_zero_when_tip_rewinds_below_commit() {
        assert_eq!(confirmation_count(9, 10), 0);
        assert_eq!(confirmation_count(10, 10), 1);
        assert_eq!(confirmation_count(12, 10), 3);
    }
}
#[cfg(test)]
mod worker_cmd_tests {
    use super::*;
    use crate::process::ProcessEntry;
    use crate::rpc::{LiveCell, Rpc, RpcError, TxStatus};
    use crate::ssri::SsriError;
    use crate::ssri::SsriHost;
    use crate::type_id::{type_id_script_hash, TypeIdIdentity};
    use cid_process_executor::{AssembledTx, MockHost};
    use ckb_types::core::{ScriptHashType, TransactionView};
    use ckb_types::packed::Byte32;
    use std::time::Duration;

    struct EmptyRpc;
    crate::impl_host_query_rpc_stubs!(EmptyRpc);
    impl Rpc for EmptyRpc {
        fn list_live_intentions(
            &self,
            _: &[u8; 32],
            _: ScriptHashType,
        ) -> Result<Vec<LiveCell>, RpcError> {
            Ok(vec![])
        }
        fn get_live_process_by_type_hash(
            &self,
            _: &[u8; 32],
        ) -> Result<Option<LiveCell>, RpcError> {
            Ok(None)
        }
        fn find_live_cells_by_type_script(
            &self,
            _: &ckb_types::packed::Script,
            _: usize,
        ) -> Result<Vec<LiveCell>, RpcError> {
            Ok(vec![])
        }
        fn dry_run_transaction(&self, _: &TransactionView) -> Result<(), RpcError> {
            Ok(())
        }
        fn submit_transaction(&self, _: &TransactionView) -> Result<Byte32, RpcError> {
            Err(RpcError::Unavailable("no".into()))
        }
        fn get_transaction_status(&self, _: &Byte32) -> Result<TxStatus, RpcError> {
            Err(RpcError::Unavailable("no".into()))
        }
        fn tip_block_number(&self) -> Result<u64, RpcError> {
            Ok(0)
        }
    }

    struct NopSsri;
    impl SsriHost for NopSsri {
        fn new_context(&self, _: &[u8]) -> Result<Vec<u8>, SsriError> {
            Ok(Vec::new())
        }
        fn get_batch_plan(&self, _: &[u8]) -> Result<cid_intention_filter::BatchPlan, SsriError> {
            Ok(cid_intention_filter::BatchPlan {
                max_intentions: 4,
                order: cid_intention_filter::Order::Asc,
                handle_size: 4,
            })
        }
        fn handle(
            &self,
            _: &[u8],
            request: &cid_intention_filter::HandleRequest,
        ) -> Result<Vec<u8>, SsriError> {
            Ok(request.context.clone())
        }
        fn assemble(
            &self,
            _: &[u8],
            _: &[u8],
            _: MockHost,
        ) -> Result<Option<AssembledTx>, SsriError> {
            Err(SsriError::Unusable("stub".into()))
        }
    }

    fn entry(state: [u8; 32], code: [u8; 32]) -> ProcessEntry {
        ProcessEntry {
            identity_type_hash: type_id_script_hash(&state),
            identity: TypeIdIdentity::new(state),
            code: TypeIdIdentity::new(code),
            ssri_elf_path: None,
        }
    }

    fn cfg() -> LoopConfig {
        LoopConfig {
            cid_code_hash: [0xC1; 32],
            hash_type: ScriptHashType::Type,
            poll_interval: Duration::from_secs(1),
            extra_cell_deps: vec![ckb_types::packed::CellDep::new_builder()
                .out_point(
                    ckb_types::packed::OutPoint::new_builder()
                        .tx_hash(ckb_types::packed::Byte32::from_slice(&[0xDEu8; 32]).unwrap())
                        .index(0u32.pack())
                        .build(),
                )
                .dep_type(ckb_types::core::DepType::Code.into())
                .build()],
            type_id_code_deps: vec![],
            confirmation_depth: 1,
            extra_scan_locks: vec![],
            refund_policy: Default::default(),
            max_assembled_tx_bytes: 512 * 1024,
        }
    }

    #[test]
    fn worker_command_register_and_delete_take_effect_on_tick() {
        let cmds = Arc::new(WorkerCommands::default());
        let rpc = Arc::new(EmptyRpc);
        let ssri = Arc::new(NopSsri);
        let mut loop_ = DigestLoop::with_workers(
            rpc.clone(),
            NopClock,
            ssri.clone(),
            cfg(),
            WorkerPool::new(rpc, ssri),
            Some(cmds.clone()),
        );
        assert!(loop_.workers().is_empty());

        let e = entry([0x11; 32], [0x22; 32]);
        let hash = e.identity_type_hash;
        cmds.enqueue(WorkerCommand::Register(e));
        let _ = loop_.tick();
        assert!(
            loop_.workers().contains(&hash),
            "register must spawn worker"
        );

        cmds.enqueue(WorkerCommand::delete(hash));
        let _ = loop_.tick();
        assert!(
            !loop_.workers().contains(&hash),
            "delete must stop idle worker"
        );
    }

    #[test]
    fn delete_queued_after_scan_preserves_a_pending_failure_at_dispatch() {
        let cmds = Arc::new(WorkerCommands::default());
        let rpc = Arc::new(EmptyRpc);
        let ssri = Arc::new(NopSsri);
        let worker = entry([0x11; 32], [0x22; 32]);
        let hash = worker.identity_type_hash;
        let pool = WorkerPool::from_entries(vec![worker], rpc.clone(), ssri.clone());
        let digest = DigestLoop::with_workers(rpc, NopClock, ssri, cfg(), pool, Some(cmds.clone()));
        let process = ResolvedProcess {
            type_hash: hash,
            live_cell: LiveCell {
                out_point: Default::default(),
                output: Default::default(),
                data: vec![],
            },
            binary: vec![],
            code_cell: None,
        };
        // Enter the post-scan guard directly so the test never races a registry thread.
        assert!(cmds.enqueue(WorkerCommand::delete(hash)));
        let dispatch = |report: &mut ProcessReport| {
            digest.dispatch_process_batch(
                hash,
                &process,
                vec![],
                NopSsri.get_batch_plan(&[]).unwrap(),
                vec![],
                report,
            );
        };
        let mut healthy = ProcessReport {
            status: ProcessStatus::Healthy,
            ..Default::default()
        };
        dispatch(&mut healthy);
        assert_eq!(healthy.status, ProcessStatus::Updating);

        let mut failed = ProcessReport::default();
        failed.fail(ProcessStatus::PendingUnavailable, "pending tip rewound");
        dispatch(&mut failed);
        assert_eq!(failed.status, ProcessStatus::PendingUnavailable);
        assert_eq!(failed.last_error.as_deref(), Some("pending tip rewound"));
        assert!(!digest.workers().get(&hash).unwrap().batch_outstanding());
    }

    #[test]
    fn worker_command_delete_deferred_while_in_flight() {
        let cmds = Arc::new(WorkerCommands::default());
        let e = entry([0x33; 32], [0x44; 32]);
        let hash = e.identity_type_hash;
        let rpc = Arc::new(EmptyRpc);
        let ssri = Arc::new(NopSsri);
        let pool = WorkerPool::from_entries(vec![e], rpc.clone(), ssri.clone());
        pool.get(&hash).unwrap().with_state_mut(|w| {
            w.submit.pending.insert(
                vec![0x01],
                crate::submit::PendingTx {
                    submitted_at: std::time::Instant::now(),
                    consumed: vec![],
                    created: vec![],
                    seen_committed: false,
                    currently_committed: false,
                    admission_deadline: None,
                },
            );
        });
        let mut loop_ =
            DigestLoop::with_workers(rpc, NopClock, ssri, cfg(), pool, Some(cmds.clone()));
        cmds.enqueue(WorkerCommand::delete(hash));
        let _ = loop_.tick();
        assert!(
            loop_.workers().contains(&hash),
            "in-flight delete must stay deferred"
        );
        assert_eq!(cmds.queued().len(), 1);
        assert!(matches!(cmds.queued()[0], WorkerCommand::Delete { .. }));

        // P0-1: re-register must invalidate the deferred delete.
        let e2 = entry([0x33; 32], [0x44; 32]);
        cmds.enqueue(WorkerCommand::Register(e2));
        let _ = loop_.tick();
        assert!(
            loop_.workers().contains(&hash),
            "re-register must keep worker; stale delete must not apply"
        );
        assert!(
            cmds.queued()
                .iter()
                .all(|c| { !matches!(c, WorkerCommand::Delete { hash: h, .. } if *h == hash) }),
            "no stale Delete may remain after re-register"
        );
    }
}
