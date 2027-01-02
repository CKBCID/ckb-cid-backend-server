//! Process engine round: handle feed → assemble → dry-run / submit.

use crate::assemble::{
    adjust_fee_after_merged_cell_deps, execution_from_assembled, validate_assembled_tx,
    with_confirmation_header_deps, AssembleError, ExecutionSkeleton, HeaderDepError,
};
use crate::fee::CidLockIdentity;
use crate::host_query::HostQueryRpc;
use crate::process::{validate_state_cid_binding, ResolvedProcess};
use crate::rpc::{out_point_key, LiveCell, Rpc, RpcError};
use crate::scan::TickScanLimits;
use crate::scan::{intention_scan_bytes, scan_intention_page, ScannedIntention};
use crate::ssri::{
    draft_cell_deps_for_batch, draft_cells_for_feed, handle_intentions, intention_draft_cell,
    SsriError, SsriFailures, SsriHost, SsriStage, PROCESS_LOCK_ARGS_INVALID,
    STATE_CAPACITY_INSUFFICIENT,
};
use crate::submit::{dry_run_gate, submit_execution, transaction_fingerprint, DryRunGate};
use crate::type_id::TYPE_ID_CODE_HASH;
use crate::worker_commands::{BatchCancellation, Submission, WorkerCommands};
use crate::workers::ProcessWorkerState;
use cid_intention_filter::BatchPlan;
use cid_process_executor::AssembledTx;
use cid_protocol::CidArgs;
use ckb_types::core::ScriptHashType;
use ckb_types::packed::{CellDep, CellOutput, OutPoint};
use ckb_types::prelude::{Entity, Unpack};
use std::fmt::Write as _;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

const LOG_TARGET: &str = "cid_backend";
const DEFAULT_MAX_ASSEMBLED_TX_BYTES: usize = 512 * 1024;
const AUDITED_EXAMPLE_DATA_HASH: [u8; 32] = [
    0x23, 0x74, 0xe4, 0x55, 0xd8, 0xcd, 0xca, 0xe5, 0xd5, 0x38, 0x72, 0x57, 0xec, 0x0d, 0x5b, 0x33,
    0x11, 0x4d, 0x3b, 0x53, 0x38, 0xd8, 0x23, 0xd5, 0xe3, 0x88, 0xb5, 0xa0, 0xa7, 0x67, 0xf2, 0x26,
];

fn hex_pref(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(2 + bytes.len() * 2);
    s.push_str("0x");
    for b in bytes {
        let _ = write!(&mut s, "{b:02x}");
    }
    s
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BatchOutcome {
    SubmittedProcess,
    Submitted,
    Continue,
    /// A queued registration or deletion prevented submission.
    CancelledForUpdate,
    ProcessOccupied,
    /// Leave cells live and advance without caching a verdict.
    RetryLater,
    RpcUnavailable,
    Quarantined,
    Unfunded,
    SsriFailed,
    /// Assemble returned none — skip this round without error.
    SkippedNone,
}

#[derive(Debug, Default, Clone)]
pub struct BatchReportDelta {
    pub submitted: usize,
    pub skipped: usize,
    pub scanned: usize,
    pub scan_failed: bool,
    pub conflicts: usize,
    /// Newly observed permanent dry-run and submission rejections.
    pub rejected: usize,
    /// Temporary pool policy failures, e.g. minimum fee changes.
    pub policy_rejected: usize,
    /// Sends with unknown admission, tracked under the local transaction hash.
    pub ambiguous: usize,
    pub ssri_failures: SsriFailures,
    pub last_error: Option<String>,
}

pub(crate) struct ProcessBatchParams<'a> {
    pub hash: [u8; 32],
    pub state: Arc<Mutex<ProcessWorkerState>>,
    pub process: &'a ResolvedProcess,
    pub execution_code_key: &'a [u8],
    pub tick_cell_deps: &'a [CellDep],
    pub cid_locks: &'a [CidLockIdentity],
    pub max_assembled_tx_bytes: usize,
    pub job_epoch: u64,
    pub epoch: Arc<AtomicU64>,
    pub plan: BatchPlan,
    pub initial_context: Vec<u8>,
    pub cid_code_hash: [u8; 32],
    pub hash_type: ScriptHashType,
    pub scan_limits: TickScanLimits,
    pub scan_clock: Arc<dyn Fn() -> Instant + Send + Sync>,
    pub commands: Option<Arc<WorkerCommands>>,
}

struct BatchLease<'a> {
    epoch: &'a AtomicU64,
    job_epoch: u64,
    commands: Option<&'a WorkerCommands>,
    hash: [u8; 32],
}

impl BatchLease<'_> {
    fn check_epoch(&self) -> Result<(), BatchCancellation> {
        if self.epoch.load(Ordering::SeqCst) != self.job_epoch {
            return Err(BatchCancellation::WorkerError(
                "worker: RunBatch cancelled (stale epoch)",
            ));
        }
        Ok(())
    }

    fn ensure_current(&self) -> Result<(), BatchCancellation> {
        self.check_epoch()?;
        if let Some(commands) = self.commands {
            commands.ensure_current(self.hash)?;
        }
        Ok(())
    }

    fn begin_submission(&self) -> Result<Option<Submission<'_>>, BatchCancellation> {
        self.check_epoch()?;
        self.commands
            .map(|cmds| cmds.begin_submission(self.hash))
            .transpose()
    }
}

fn mark_cancelled(
    report: &mut BatchReportDelta,
    skipped: usize,
    reason: BatchCancellation,
) -> BatchOutcome {
    report.skipped += skipped;
    match reason {
        BatchCancellation::RegistryUpdate => BatchOutcome::CancelledForUpdate,
        BatchCancellation::WorkerError(error) => {
            report.last_error = Some(error.into());
            BatchOutcome::Continue
        }
    }
}

pub(crate) fn run_process_batch<R, S>(
    rpc: Arc<R>,
    ssri: &S,
    params: ProcessBatchParams<'_>,
) -> (BatchOutcome, BatchReportDelta)
where
    R: Rpc + HostQueryRpc + Send + Sync + 'static,
    S: SsriHost,
{
    let ProcessBatchParams {
        hash,
        ref state,
        process,
        ..
    } = params;
    let lease = BatchLease {
        epoch: &params.epoch,
        job_epoch: params.job_epoch,
        commands: params.commands.as_deref(),
        hash,
    };
    let mut report = BatchReportDelta::default();

    {
        let worker = state.lock().expect("process worker state");
        if worker.is_process_quarantined(process) {
            report.last_error = Some("Process quarantined (exit 41)".into());
            return (BatchOutcome::Quarantined, report);
        }
        if worker.submit.pending_occupies(&process.live_cell.out_point) {
            tracing::warn!(
                target: LOG_TARGET,
                event = "tick.skip",
                reason = "process_occupied",
            );
            return (BatchOutcome::ProcessOccupied, report);
        }
    }

    if let Err(reason) = lease.ensure_current() {
        return (mark_cancelled(&mut report, 0, reason), report);
    }

    let cell_deps = draft_cell_deps_for_batch(process, params.tick_cell_deps);
    if cell_deps.is_empty() {
        tracing::warn!(
            target: LOG_TARGET,
            event = "tick.skip",
            reason = "cell_deps_required",
        );
        report.last_error = Some(
            "cell_deps required for submit: resolve CID/Process code deps into the draft".into(),
        );
        return (BatchOutcome::Continue, report);
    }

    let tip = match rpc.tip_block_number() {
        Ok(t) => t,
        Err(e) => {
            report.last_error = Some(format!("tip block: {e}"));
            return (BatchOutcome::Continue, report);
        }
    };

    let tick_started = (params.scan_clock)();
    let scan_start_cursor = {
        let worker = state.lock().expect("process worker state");
        worker.scan_cursor.clone()
    };
    let scan = match scan_and_handle_tick(rpc.clone(), ssri, &params, &mut report) {
        Ok(scan) => scan,
        Err(TickScanError::Scan(error)) => {
            tracing::warn!(target: LOG_TARGET, event = "scan.unavailable", error = %error);
            report.scan_failed = true;
            report.last_error = Some(format!("scan error: {error}"));
            return (BatchOutcome::Continue, report);
        }
        Err(TickScanError::Handle(SsriError::ContextTooLarge)) => {
            tracing::warn!(
                target: LOG_TARGET,
                event = "ssri.context_too_large",
                process_type_hash = %hex_pref(&hash),
            );
            report.last_error = Some("Process context exceeds argv budget".into());
            return (BatchOutcome::SsriFailed, report);
        }
        Err(TickScanError::Handle(error)) => {
            tracing::warn!(target: LOG_TARGET, event = "ssri.handle_failed",
                process_type_hash = %hex_pref(&hash), %error);
            report.last_error = Some(format!("Process.handle: {error}"));
            return (BatchOutcome::SsriFailed, report);
        }
    };

    {
        let mut worker = state.lock().expect("process worker state");
        worker.scan_cursor = scan.next_cursor.clone();
    }
    report.scanned = scan.scanned;
    report.skipped += scan.skipped;

    if scan.incomplete && !scan.assemble_now {
        tracing::info!(
            target: LOG_TARGET,
            event = "tick.scan_capped",
            process_type_hash = %hex_pref(&hash),
            scanned = scan.scanned,
        );
        return (BatchOutcome::Continue, report);
    }

    let batch = scan.fed;
    report.last_error = scan.last_error.map(|e| format!("Process.handle: {e}"));
    // Grill 8.10: every handle call was skipped → end the round, no assemble.
    if !scan.any_handled {
        tracing::info!(target: LOG_TARGET, event = "ssri.handle_all_skipped",
            process_type_hash = %hex_pref(&hash), fed = batch.len());
        report.skipped += batch.len();
        let outcome = if report.last_error.is_some() {
            BatchOutcome::SsriFailed
        } else {
            BatchOutcome::SkippedNone
        };
        return (outcome, report);
    }
    let context = scan.context;

    if let Err(reason) = lease.ensure_current() {
        return (mark_cancelled(&mut report, batch.len(), reason), report);
    }

    // Rewind once so the next eligible tick can replay the fed Intentions.
    // A consistently slow scan must still get an assemble attempt.
    let over_budget =
        (params.scan_clock)().duration_since(tick_started) >= params.scan_limits.time_budget;
    let defer_assemble = {
        let mut worker = state.lock().expect("process worker state");
        worker.assemble_deferred = over_budget && !worker.assemble_deferred;
        if worker.assemble_deferred {
            worker.scan_cursor = scan_start_cursor;
        }
        worker.assemble_deferred
    };
    if defer_assemble {
        tracing::info!(
            target: LOG_TARGET,
            event = "tick.assemble_capped",
            process_type_hash = %hex_pref(&hash),
            fed = batch.len(),
        );
        return (BatchOutcome::Continue, report);
    }

    let cells = draft_cells_for_feed(&batch, process);
    let assembled = match ssri
        .assemble_live(rpc.clone(), &process.binary, &context, &cells, tip)
        .inspect_err(|error| report.ssri_failures.record(SsriStage::Assemble, error))
    {
        Ok(None) => {
            tracing::info!(target: LOG_TARGET, event = "assemble.none",
                process_type_hash = %hex_pref(&hash), fed = batch.len());
            report.skipped += batch.len();
            return (BatchOutcome::SkippedNone, report);
        }
        Ok(Some(tx)) => tx.with_merged_cell_deps(&cell_deps),
        Err(SsriError::Incompatible(PROCESS_LOCK_ARGS_INVALID)) => {
            mark_process_unhealthy(hash, process, state, &mut report);
            report.skipped += batch.len();
            return (BatchOutcome::Quarantined, report);
        }
        Err(SsriError::Incompatible(STATE_CAPACITY_INSUFFICIENT))
            if can_pause_on_exit_37(process) =>
        {
            tracing::warn!(target: LOG_TARGET, event = "assemble.process_unfunded",
                process_type_hash = %hex_pref(&hash), out_point = ?process.live_cell.out_point,
                code = STATE_CAPACITY_INSUFFICIENT);
            state
                .lock()
                .expect("process worker state")
                .mark_process_unfunded(process);
            report.last_error = Some("Process assembly failed (exit 37: no fee headroom)".into());
            report.skipped += batch.len();
            return (BatchOutcome::Unfunded, report);
        }
        Err(error) => {
            tracing::warn!(target: LOG_TARGET, event = "assemble.batch_failed",
                process_type_hash = %hex_pref(&hash), %error);
            report.last_error = Some(format!("Process.assemble: {error}"));
            report.skipped += batch.len();
            return (BatchOutcome::SsriFailed, report);
        }
    };

    let max_tx_bytes = if params.max_assembled_tx_bytes == 0 {
        DEFAULT_MAX_ASSEMBLED_TX_BYTES
    } else {
        params.max_assembled_tx_bytes
    };

    let skeleton = match prepare_execution(
        rpc.as_ref(),
        &assembled,
        &batch,
        process,
        max_tx_bytes,
        params.cid_locks,
    ) {
        Ok(skeleton) => skeleton,
        Err(PreparationError::NonLiveInput(op)) => {
            report.last_error = Some(format!("guest-added input {op:?} is not live"));
            report.skipped += batch.len();
            return (BatchOutcome::Continue, report);
        }
        Err(PreparationError::Rejected(error)) => {
            report.last_error = Some(error.to_string());
            let fp =
                transaction_fingerprint(assembled.as_molecule_bytes(), params.execution_code_key);
            state
                .lock()
                .expect("process worker state")
                .submit
                .remember_rejection(fp);
            report.skipped += batch.len();
            return (BatchOutcome::Continue, report);
        }
        Err(PreparationError::UnsafeFunding) => {
            report.last_error = Some("unsafe guest funding input".into());
            report.skipped += batch.len();
            return (BatchOutcome::Continue, report);
        }
        Err(PreparationError::InputLookup(error)) => {
            report.last_error = Some(format!("verify guest-added input: {error}"));
            report.skipped += batch.len();
            return (BatchOutcome::RetryLater, report);
        }
    };

    if let Some(outcome) = submit_digest(
        rpc.as_ref(),
        &params,
        &lease,
        &batch,
        &skeleton,
        &mut report,
    ) {
        // Handle-chunk skips are already included in scan.skipped.
        return (outcome, report);
    }
    report.skipped += batch.len();
    (BatchOutcome::RetryLater, report)
}

struct TickScanHandle {
    fed: Vec<ScannedIntention>,
    context: Vec<u8>,
    any_handled: bool,
    assemble_now: bool,
    incomplete: bool,
    scanned: usize,
    skipped: usize,
    last_error: Option<SsriError>,
    next_cursor: Vec<u8>,
    exhausted: bool,
}

enum TickScanError {
    Scan(RpcError),
    Handle(SsriError),
}

fn scan_and_handle_tick<R, S>(
    rpc: Arc<R>,
    ssri: &S,
    params: &ProcessBatchParams<'_>,
    report: &mut BatchReportDelta,
) -> Result<TickScanHandle, TickScanError>
where
    R: Rpc + HostQueryRpc + Send + Sync + 'static,
    S: SsriHost,
{
    let started = (params.scan_clock)();
    let limits = params.scan_limits;
    let start_cursor = {
        let worker = params.state.lock().expect("process worker state");
        worker.scan_cursor.clone()
    };
    let mut pass = scan_handle_pass(
        rpc.clone(),
        ssri,
        params,
        report,
        &start_cursor,
        started,
        limits,
    )?;
    // Wrap to the start when this pass exhausted with no matching Intentions.
    if pass.exhausted && pass.scanned == 0 && !start_cursor.is_empty() && !pass.incomplete {
        pass =
            scan_handle_pass(rpc, ssri, params, report, &[], started, limits).map_err(|error| {
                if let TickScanError::Scan(ref e) = error {
                    tracing::warn!(
                        target: LOG_TARGET,
                        event = "scan.wrap_failed",
                        error = %e,
                    );
                }
                error
            })?;
    }
    if pass.exhausted && !pass.incomplete && !pass.assemble_now {
        pass.next_cursor.clear();
    }
    Ok(pass)
}

fn scan_handle_pass<R, S>(
    rpc: Arc<R>,
    ssri: &S,
    params: &ProcessBatchParams<'_>,
    report: &mut BatchReportDelta,
    start_cursor: &[u8],
    started: Instant,
    limits: TickScanLimits,
) -> Result<TickScanHandle, TickScanError>
where
    R: Rpc + HostQueryRpc + Send + Sync + 'static,
    S: SsriHost,
{
    let mut cursor = start_cursor.to_vec();
    let mut context = params.initial_context.clone();
    let mut fed = Vec::new();
    let mut scanned = 0usize;
    let mut skipped = 0usize;
    let mut memory = 0usize;
    let mut pages = 0usize;
    let mut any_handled = false;
    let mut assemble_now = false;
    let mut incomplete = false;
    let mut exhausted = false;
    let mut last_error = None;

    loop {
        if pages >= limits.max_pages
            || (params.scan_clock)().duration_since(started) >= limits.time_budget
            || memory >= limits.max_memory_bytes
        {
            incomplete = true;
            break;
        }
        let page = scan_intention_page(
            rpc.as_ref(),
            &params.cid_code_hash,
            params.hash_type,
            &params.hash,
            params.plan.order,
            &cursor,
            limits.page_limit,
        )
        .map_err(TickScanError::Scan)?;
        pages += 1;
        if page.raw_len == 0 {
            exhausted = true;
            cursor.clear();
            break;
        }

        let memory_before_page = memory;
        let mut page_items = Vec::new();
        for item in page.items {
            scanned += 1;
            if !item.has_supported_user_lock() {
                skipped += 1;
                continue;
            }
            match item.belongs_to_process(&params.cid_code_hash, &params.process.type_hash) {
                Ok(()) => {}
                Err(_) => {
                    skipped += 1;
                    continue;
                }
            }
            let in_flight = {
                let worker = params.state.lock().expect("process worker state");
                worker
                    .submit
                    .in_flight
                    .contains(&out_point_key(&item.out_point))
            };
            if in_flight {
                skipped += 1;
                continue;
            }
            memory = memory.saturating_add(intention_scan_bytes(&item));
            page_items.push(item);
        }

        // Cursors only advance by page. Allow one page of matching items
        // even if it exceeds the budget, or every tick would rewind here.
        // handle_intentions chunks it and the loop guard stops further reads.
        if memory_before_page > 0 && memory > limits.max_memory_bytes {
            incomplete = true;
            cursor = page.page_cursor;
            break;
        }

        if !page_items.is_empty() {
            let feed = handle_intentions(
                ssri,
                rpc.clone(),
                &params.process.binary,
                context.clone(),
                &page_items,
                params.plan.handle_size,
                &mut report.ssri_failures,
            )
            .map_err(TickScanError::Handle)?;
            skipped += feed.skipped;
            if feed.last_error.is_some() {
                last_error = feed.last_error;
            }
            let handled_now = feed.handled.len();
            if feed.any_handled {
                any_handled = true;
                context = feed.context;
                fed.extend(feed.handled);
            }
            if feed.assemble_now {
                assemble_now = true;
                // Indexer cursors are page-granular. If this page was only
                // partly handled, keep the page start so later Intents on it
                // are not skipped. If every routed Intention on the page was
                // handled, advance to the next page.
                if handled_now + feed.skipped >= page_items.len() {
                    cursor = page.next_cursor.clone();
                    exhausted = page.exhausted;
                    if exhausted {
                        cursor.clear();
                    }
                } else {
                    cursor = page.page_cursor;
                }
                break;
            }
        }

        if page.exhausted {
            exhausted = true;
            cursor.clear();
            break;
        }
        cursor = page.next_cursor;
        if (params.scan_clock)().duration_since(started) >= limits.time_budget
            || pages >= limits.max_pages
        {
            incomplete = !exhausted;
            break;
        }
    }

    Ok(TickScanHandle {
        fed,
        context,
        any_handled,
        assemble_now,
        incomplete,
        scanned,
        skipped,
        last_error,
        next_cursor: cursor,
        exhausted,
    })
}

fn can_pause_on_exit_37(process: &ResolvedProcess) -> bool {
    use crate::fee::cell_occupied_capacity;
    cell_occupied_capacity(&process.live_cell.output, &process.live_cell.data)
        .is_some_and(|occupied| process.live_cell.capacity() <= occupied)
        && process.verdict_code_cell().is_some_and(|code| {
            let data_hash: [u8; 32] = CellOutput::calc_data_hash(&code.data).unpack();
            data_hash == AUDITED_EXAMPLE_DATA_HASH
        })
}

fn submit_digest<R: Rpc>(
    rpc: &R,
    params: &ProcessBatchParams<'_>,
    lease: &BatchLease<'_>,
    batch: &[ScannedIntention],
    skeleton: &ExecutionSkeleton,
    report: &mut BatchReportDelta,
) -> Option<BatchOutcome> {
    let state = &params.state;
    let process = params.process;
    let consumed_process = skeleton
        .tx
        .inputs()
        .into_iter()
        .any(|i| i.previous_output() == process.live_cell.out_point);
    let fp = transaction_fingerprint(skeleton.tx.data().as_slice(), params.execution_code_key);

    {
        let worker = state.lock().expect("process worker state");
        if worker.submit.rejected_combos.contains(&fp) {
            report.last_error = Some("previously rejected transaction".into());
            return None;
        }
    }

    let consumed: Vec<_> = skeleton
        .tx
        .inputs()
        .into_iter()
        .map(|i| i.previous_output())
        .collect();

    match dry_run_gate(rpc, &skeleton.tx) {
        DryRunGate::Rejected(m) => {
            let mut worker = state.lock().expect("process worker state");
            worker.submit.remember_rejection(fp);
            report.rejected += 1;
            report.last_error = Some(format!("dry-run rejected: {m}"));
            return None;
        }
        DryRunGate::Skip(RpcError::Conflict(m)) => {
            report.conflicts += 1;
            report.last_error = Some(format!("dry-run conflict: {m}"));
            return None;
        }
        DryRunGate::Skip(RpcError::PoolPolicyRejected(m)) => {
            report.policy_rejected += 1;
            report.last_error = Some(format!("dry-run pool policy rejected: {m}"));
            return None;
        }
        DryRunGate::Skip(m) => {
            report.last_error = Some(format!("dry-run: {m}"));
            report.skipped += batch.len();
            return Some(BatchOutcome::RetryLater);
        }
        DryRunGate::Proceed => {}
    }

    let mut worker = state.lock().expect("process worker state");
    let submission = match lease.begin_submission() {
        Ok(submission) => submission,
        Err(reason) => return Some(mark_cancelled(report, batch.len(), reason)),
    };
    let result = submit_execution(rpc, skeleton, &mut worker.submit, &consumed);
    if let Some(submission) = submission.as_ref() {
        if matches!(result, Ok(_) | Err(RpcError::Unavailable(_))) {
            submission.record_pending();
        }
    }
    match result {
        Ok(tx_hash) => {
            tracing::info!(
                target: LOG_TARGET,
                event = "submit.ok",
                tx_hash = %hex_pref(tx_hash.as_slice()),
            );
            report.submitted += 1;
            if consumed_process {
                Some(BatchOutcome::SubmittedProcess)
            } else {
                Some(BatchOutcome::Submitted)
            }
        }
        Err(RpcError::Conflict(m)) => {
            report.conflicts += 1;
            report.last_error = Some(format!("submit conflict: {m}"));
            None
        }
        Err(RpcError::SubmitRejected(m)) => {
            worker.submit.remember_rejection(fp);
            report.rejected += 1;
            report.last_error = Some(format!("submit rejected: {m}"));
            None
        }
        Err(RpcError::PoolPolicyRejected(m)) => {
            report.policy_rejected += 1;
            report.last_error = Some(format!("submit pool policy rejected: {m}"));
            None
        }
        Err(e) => {
            if matches!(e, RpcError::Unavailable(_)) {
                report.ambiguous += 1;
            }
            report.last_error = Some(format!("submit failed: {e}"));
            report.skipped += batch.len();
            Some(BatchOutcome::RetryLater)
        }
    }
}

enum PreparationError {
    Rejected(AssembleError),
    UnsafeFunding,
    NonLiveInput(OutPoint),
    InputLookup(RpcError),
}

fn prepare_execution(
    rpc: &impl HostQueryRpc,
    assembled: &AssembledTx,
    fed: &[ScannedIntention],
    process: &ResolvedProcess,
    max_size: usize,
    cid_locks: &[CidLockIdentity],
) -> Result<ExecutionSkeleton, PreparationError> {
    // The guest cannot know the block hashes of the cells it spends, so the
    // host attaches them here — before the fee is recomputed, because every
    // header dep lengthens the transaction.
    let assembled = match with_confirmation_header_deps(assembled, fed, rpc) {
        Ok(tx) => tx,
        Err(HeaderDepError::Lookup(error)) => {
            tracing::warn!(target: LOG_TARGET, event = "assemble.header_deps_lookup_failed",
                %error);
            return Err(PreparationError::InputLookup(error));
        }
        // A live Intention's creating block always exists, so a missing hash
        // means node/indexer disagreement. Retry next tick: `Rejected` writes a
        // permanent fingerprint into `rejected_combos`.
        Err(HeaderDepError::Missing { number }) => {
            tracing::warn!(target: LOG_TARGET, event = "assemble.header_deps_missing",
                confirmation_block_number = number);
            return Err(PreparationError::InputLookup(RpcError::Unavailable(
                format!("no block hash for Intention confirmation height {number}"),
            )));
        }
        Err(error) => {
            tracing::warn!(target: LOG_TARGET, event = "assemble.header_deps_failed", %error);
            return Err(PreparationError::Rejected(AssembleError::InvalidAssembled(
                error.to_string(),
            )));
        }
    };
    validate_assembled_tx(&assembled, fed, process, max_size).map_err(|error| {
        let reason = match error {
            AssembleError::SizeLimit { .. } => "size_limit",
            _ => "guest_tx",
        };
        tracing::warn!(target: LOG_TARGET, event = "assemble.invalid", reason, %error);
        PreparationError::Rejected(error)
    })?;

    // Extra funding: live, and must not smuggle unfed Intention / foreign Process state.
    let mut input_capacity = 0u128;
    for input in &assembled.inputs {
        let op = input.previous_output();
        if op == process.live_cell.out_point {
            input_capacity += u128::from(process.live_cell.capacity());
            continue;
        }
        if let Some(item) = fed.iter().find(|item| item.out_point == op) {
            input_capacity += u128::from(item.capacity);
            continue;
        }
        let Some(cell) = rpc
            .get_live_cell(&op)
            .map_err(PreparationError::InputLookup)?
        else {
            tracing::warn!(target: LOG_TARGET, event = "assemble.invalid",
                reason = "funding_input_not_live", out_point = ?op);
            return Err(PreparationError::NonLiveInput(op));
        };
        let lock = cell.lock();
        let is_process_state = lock.hash_type() == ScriptHashType::Type.into()
            && cell.type_script().is_some_and(|script| {
                script.code_hash().as_slice() == TYPE_ID_CODE_HASH
                    && script.hash_type() == ScriptHashType::Type.into()
                    && script.args().raw_data().len() == 32
            })
            && cid_locks
                .first()
                .is_some_and(|cid| validate_state_cid_binding(&cell, *cid).is_ok());
        if is_process_state {
            tracing::warn!(target: LOG_TARGET, event = "assemble.invalid",
                reason = "process_state_funding_input", out_point = ?op);
            return Err(PreparationError::UnsafeFunding);
        }
        let code_hash: [u8; 32] = lock.code_hash().unpack();
        if cid_locks.iter().any(|identity| {
            code_hash == identity.code_hash && lock.hash_type() == identity.hash_type.into()
        }) || CidArgs::decode(&lock.args().raw_data()).is_ok()
        {
            // Intention-looking input that was not fed this round.
            tracing::warn!(target: LOG_TARGET, event = "assemble.invalid",
                reason = "unselected_intention", out_point = ?op);
            return Err(PreparationError::UnsafeFunding);
        }
        input_capacity += u128::from(cell.capacity());
    }
    adjust_fee_after_merged_cell_deps(&assembled, process, input_capacity)
        .and_then(|adjusted| execution_from_assembled(&adjusted))
        .map_err(|error| {
            tracing::warn!(target: LOG_TARGET, event = "assemble.fee_adjust_failed", %error);
            PreparationError::Rejected(error)
        })
}

fn mark_process_unhealthy(
    hash: [u8; 32],
    process: &ResolvedProcess,
    state: &Mutex<ProcessWorkerState>,
    report: &mut BatchReportDelta,
) {
    tracing::error!(target: LOG_TARGET, event = "process.unhealthy",
        process_type_hash = %hex_pref(&hash), out_point = ?process.live_cell.out_point,
        code = PROCESS_LOCK_ARGS_INVALID, reason = "ProcessLockArgsInvalid");
    state
        .lock()
        .expect("process worker state")
        .quarantine_process(process);
    report.last_error = Some("Process assembly failed (exit 41: ProcessLockArgsInvalid)".into());
}

/// Kept for refund helpers that still snapshot Intention cells.
#[allow(dead_code)]
fn intention_snapshot(item: &ScannedIntention) -> LiveCell {
    let draft = intention_draft_cell(item);
    LiveCell {
        out_point: draft.out_point,
        output: draft.output,
        data: draft.data,
    }
}
