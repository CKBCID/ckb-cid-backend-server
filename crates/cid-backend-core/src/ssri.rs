use crate::host_query::{seed_host_for_batch, HostQueryRpc, RpcHostQuery};
use crate::process::ResolvedProcess;
use crate::scan::ScannedIntention;
use cid_intention_filter::{
    encode_intention_list, encode_table, BatchPlan, HandleRequest, IntentionCell,
};
use cid_process_executor::{AssembledTx, DraftCell, ExecutorError, MockHost, ProcessExecutor};
use ckb_types::core::DepType;
use ckb_types::packed::{CellDep, Script};
use ckb_types::prelude::*;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

/// Application-level incompatibility reported by the pinned Process protocol.
pub const INCOMPATIBLE_BATCH: i8 = 21;

/// The example guest cannot build the requested beneficiary.
pub const BENEFICIARY_MISSING: i8 = 32;
pub const HOST_QUERY_FAILED: i8 = 36;
pub const STATE_CAPACITY_INSUFFICIENT: i8 = 37;
pub const DEPOSIT_BELOW_MINIMUM: i8 = 39;
pub const CID_LOCK_MISMATCH: i8 = 40;
pub const PROCESS_LOCK_ARGS_INVALID: i8 = 41;

/// The pinned example Process rejected additional funding inputs.
pub const UNSUPPORTED_FUNDING_LOCK: i8 = 38;

/// `Process.handle` stdout: updated context plus an assemble flag.
/// Encoded as a serde_molecule table (`is_struct = false`).
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct HandleResult {
    pub context: Vec<u8>,
    /// `0` continue scanning, `1` stop and assemble. Any other value is invalid.
    pub assemble: u8,
}

pub const HANDLE_ASSEMBLE_CONTINUE: u8 = 0;
pub const HANDLE_ASSEMBLE_NOW: u8 = 1;

pub fn encode_handle_result(result: &HandleResult) -> Result<Vec<u8>, SsriError> {
    encode_table(result).map_err(|e| SsriError::Unusable(format!("encode HandleResult: {e}")))
}

pub fn decode_handle_result(bytes: &[u8]) -> Result<HandleResult, SsriError> {
    let (context, assemble) = handle_result_fields(bytes)?;
    Ok(HandleResult {
        context: context.to_vec(),
        assemble,
    })
}

// serde_molecule accepts extra table fields. Require exactly two offsets,
// a byte fixvec (u32 count followed by the context), and a single flag byte.
fn handle_result_fields(bytes: &[u8]) -> Result<(&[u8], u8), SsriError> {
    let malformed = || SsriError::InvalidHandleResult("invalid HandleResult layout".into());
    let total = u32::try_from(bytes.len()).map_err(|_| malformed())?;
    if total < 17
        || bytes[..4] != total.to_le_bytes()
        || bytes[4..8] != 12u32.to_le_bytes()
        || bytes[8..12] != (total - 1).to_le_bytes()
        || bytes[12..16] != (total - 17).to_le_bytes()
    {
        return Err(malformed());
    }
    let (&assemble, context) = bytes[16..].split_last().ok_or_else(malformed)?;
    if !matches!(assemble, HANDLE_ASSEMBLE_CONTINUE | HANDLE_ASSEMBLE_NOW) {
        return Err(SsriError::InvalidHandleResult(format!(
            "invalid HandleResult.assemble={assemble}"
        )));
    }
    Ok((context, assemble))
}

/// Practical decoded-byte budget for one `Process.handle` argv call
/// (context + intention list). Not the old 64 KiB soft cap; sized for ckb-vm
/// argv hex expansion (grill: limit = VM processing capability).
/// Equal to cid-process-executor MAX_HOST_BUFFER (1 MiB host read/write cap).
/// Split/skip is a preflight for that VM/host buffer limit.
pub const SSRI_HANDLE_ARGV_BUDGET: usize = 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SsriError {
    MethodNotFound,
    Incompatible(i8),
    Unusable(String),
    InvalidHandleResult(String),
    /// Context alone exceeds [`SSRI_HANDLE_ARGV_BUDGET`]; end round, no settle.
    ContextTooLarge,
}

impl fmt::Display for SsriError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SsriError::MethodNotFound => write!(f, "ssri method not found"),
            SsriError::Incompatible(c) => write!(f, "ssri incompatible exit {c}"),
            SsriError::Unusable(m) | SsriError::InvalidHandleResult(m) => {
                write!(f, "ssri unusable: {m}")
            }
            SsriError::ContextTooLarge => write!(f, "ssri context exceeds argv budget"),
        }
    }
}

impl std::error::Error for SsriError {}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SsriStage {
    NewContext,
    Batch,
    Handle,
    Assemble,
}

/// Sparse counters with a fixed vocabulary. Never expose guest error text or
/// arbitrary exit codes as metric labels.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SsriFailures(BTreeMap<(&'static str, &'static str), u64>);

impl SsriFailures {
    pub fn record(&mut self, stage: SsriStage, error: &SsriError) {
        let reason = match error {
            SsriError::MethodNotFound => "method_not_found",
            SsriError::Incompatible(STATE_CAPACITY_INSUFFICIENT) => "exit_37",
            SsriError::Incompatible(PROCESS_LOCK_ARGS_INVALID) => "exit_41",
            SsriError::Incompatible(_) => "incompatible",
            SsriError::Unusable(_) | SsriError::InvalidHandleResult(_) => "unusable",
            SsriError::ContextTooLarge => "context_too_large",
        };
        self.increment(stage, reason);
    }

    pub fn record_invalid_plan(&mut self) {
        self.increment(SsriStage::Batch, "invalid_plan");
    }

    fn increment(&mut self, stage: SsriStage, reason: &'static str) {
        let stage = match stage {
            SsriStage::NewContext => "new_context",
            SsriStage::Batch => "batch",
            SsriStage::Handle => "handle",
            SsriStage::Assemble => "assemble",
        };
        let count = self.0.entry((stage, reason)).or_default();
        *count = count.saturating_add(1);
    }

    pub fn merge(&mut self, other: &Self) {
        for (&labels, &delta) in &other.0 {
            let count = self.0.entry(labels).or_default();
            *count = count.saturating_add(delta);
        }
    }

    /// Nonzero counts as (stage, reason, failures) in stable label order.
    pub fn iter(&self) -> impl Iterator<Item = (&'static str, &'static str, u64)> + '_ {
        self.0
            .iter()
            .map(|(&(stage, reason), &count)| (stage, reason, count))
    }
}

pub fn map_executor_error(err: ExecutorError) -> SsriError {
    match err {
        ExecutorError::Incompatible(code) => SsriError::Incompatible(code),
        ExecutorError::VmError(m) => {
            if m == "exit code 12" {
                SsriError::MethodNotFound
            } else {
                SsriError::Unusable(format!("vm: {m}"))
            }
        }
        ExecutorError::CyclesExceeded => SsriError::Unusable("cycles exceeded".into()),
        ExecutorError::InvalidResponse(m) => SsriError::Unusable(format!("invalid response: {m}")),
    }
}

/// Process engine SSRI surface used by the sequencer.
pub trait SsriHost {
    fn new_context(&self, binary: &[u8]) -> Result<Vec<u8>, SsriError>;
    fn get_batch_plan(&self, binary: &[u8]) -> Result<BatchPlan, SsriError>;
    fn handle(&self, binary: &[u8], request: &HandleRequest) -> Result<Vec<u8>, SsriError>;
    /// Live `Process.handle`: the guest may issue host queries (e.g.
    /// `get_transaction`, 2377) against `rpc`. Default: plain `handle`, whose
    /// guest sees an empty host.
    fn handle_live<R>(
        &self,
        rpc: Arc<R>,
        binary: &[u8],
        request: &HandleRequest,
    ) -> Result<Vec<u8>, SsriError>
    where
        R: HostQueryRpc + Send + Sync + 'static,
    {
        let _ = rpc;
        self.handle(binary, request)
    }

    fn assemble(
        &self,
        binary: &[u8],
        context: &[u8],
        host: MockHost,
    ) -> Result<Option<AssembledTx>, SsriError>;

    /// Live assemble: seed [`MockHost`] by default; [`EmbeddedSsri`] uses RPC host.
    fn assemble_live<R>(
        &self,
        rpc: Arc<R>,
        binary: &[u8],
        context: &[u8],
        draft_cells: &[DraftCell],
        tip: u64,
    ) -> Result<Option<AssembledTx>, SsriError>
    where
        R: HostQueryRpc + Send + Sync + 'static,
    {
        let host = seed_host_for_batch(rpc.as_ref(), draft_cells, tip)
            .map_err(|e| SsriError::Unusable(format!("host seed: {e}")))?;
        self.assemble(binary, context, host)
    }
}

pub struct EmbeddedSsri;

impl SsriHost for EmbeddedSsri {
    fn new_context(&self, binary: &[u8]) -> Result<Vec<u8>, SsriError> {
        ProcessExecutor::new(binary.to_vec())
            .new_context()
            .map_err(map_executor_error)
    }

    fn get_batch_plan(&self, binary: &[u8]) -> Result<BatchPlan, SsriError> {
        ProcessExecutor::new(binary.to_vec())
            .get_batch_plan()
            .map_err(map_executor_error)
    }

    fn handle(&self, binary: &[u8], request: &HandleRequest) -> Result<Vec<u8>, SsriError> {
        let raw = ProcessExecutor::new(binary.to_vec())
            .handle(request)
            .map_err(map_executor_error)?;
        handle_result_fields(&raw)?;
        Ok(raw)
    }

    fn handle_live<R>(
        &self,
        rpc: Arc<R>,
        binary: &[u8],
        request: &HandleRequest,
    ) -> Result<Vec<u8>, SsriError>
    where
        R: HostQueryRpc + Send + Sync + 'static,
    {
        let raw = ProcessExecutor::new(binary.to_vec())
            .handle_with_host(request, RpcHostQuery::new(rpc))
            .map_err(map_executor_error)?;
        handle_result_fields(&raw)?;
        Ok(raw)
    }

    fn assemble(
        &self,
        binary: &[u8],
        context: &[u8],
        host: MockHost,
    ) -> Result<Option<AssembledTx>, SsriError> {
        ProcessExecutor::new(binary.to_vec())
            .assemble(context, host)
            .map_err(map_executor_error)
    }

    fn assemble_live<R>(
        &self,
        rpc: Arc<R>,
        binary: &[u8],
        context: &[u8],
        draft_cells: &[DraftCell],
        _tip: u64,
    ) -> Result<Option<AssembledTx>, SsriError>
    where
        R: HostQueryRpc + Send + Sync + 'static,
    {
        // Fresh session: live recheck after scan. Prefetch fills the session
        // cache so guest output/data/retry syscalls share those lookups.
        let host = RpcHostQuery::new(rpc);
        let out_points: Vec<_> = draft_cells
            .iter()
            .map(|cell| cell.out_point.clone())
            .collect();
        host.prefetch_live_cells(&out_points)
            .map_err(|e| SsriError::Unusable(format!("host prefetch: {e}")))?;
        ProcessExecutor::new(binary.to_vec())
            .assemble(context, host)
            .map_err(map_executor_error)
    }
}

pub(crate) fn intention_draft_cell(intent: &ScannedIntention) -> DraftCell {
    let lock = Script::new_builder()
        .code_hash(intent.lock_code_hash.pack())
        .hash_type(intent.lock_hash_type.into())
        .args(intent.lock_args.pack())
        .build();
    cid_process_executor::intention_draft_cell(
        intent.out_point.clone(),
        lock,
        intent.capacity,
        intent.type_script.clone(),
        intent.data.clone(),
        intent.confirmation_block_number,
    )
}

pub(crate) fn intention_wire_cell(intent: &ScannedIntention) -> IntentionCell {
    let draft = intention_draft_cell(intent);
    IntentionCell {
        out_point: draft.out_point.as_slice().to_vec(),
        output: draft.output.as_slice().to_vec(),
        data: draft.data,
        confirmation_block_number: intent.confirmation_block_number,
    }
}

/// Result of one round's `Process.handle` feed.
#[derive(Debug, Clone)]
pub(crate) struct HandleFeed {
    /// Context for `Process.assemble`: the last successful handle result, or
    /// the untouched initial context when no call succeeded.
    pub context: Vec<u8>,
    /// True when at least one `Process.handle` call succeeded.
    pub any_handled: bool,
    /// True when a successful handle returned `assemble = 1`.
    pub assemble_now: bool,
    /// Intentions successfully passed to a handle call that returned.
    pub handled: Vec<ScannedIntention>,
    pub skipped: usize,
    pub last_error: Option<SsriError>,
}

/// Feed intentions through `Process.handle` in chunks of `handle_size`,
/// further splitting when the encoded argv payload would exceed
/// [`SSRI_HANDLE_ARGV_BUDGET`]. A single Intention that still cannot fit with
/// the current context is skipped. If `context` alone exceeds the budget,
/// returns [`SsriError::ContextTooLarge`].
///
/// Grill 9.7 / 9.8: a failed handle skips exactly the Intentions passed to that
/// call and the round continues with the remaining chunks. Grill 9.12: the
/// context stays byte-identical across a failed call. Grill 9.4 / 9.6: an
/// Intention that still cannot fit alone is skipped and the rest continue.
pub(crate) fn handle_intentions<R: HostQueryRpc + Send + Sync + 'static>(
    ssri: &impl SsriHost,
    rpc: Arc<R>,
    binary: &[u8],
    mut context: Vec<u8>,
    intentions: &[ScannedIntention],
    handle_size: u32,
    failures: &mut SsriFailures,
) -> Result<HandleFeed, SsriError> {
    // Record at the point of failure so a later abort cannot discard earlier
    // failed chunks, and returning last_error never adds an extra failure.
    let mut record_error = |error| {
        failures.record(SsriStage::Handle, &error);
        error
    };
    if handle_size == 0 {
        return Err(record_error(SsriError::Unusable("handle_size is 0".into())));
    }
    if context.len() > SSRI_HANDLE_ARGV_BUDGET {
        return Err(record_error(SsriError::ContextTooLarge));
    }
    let size = handle_size as usize;
    let mut any_handled = false;
    let mut assemble_now = false;
    let mut handled = Vec::new();
    let mut skipped = 0;
    let mut last_error = None;
    let mut i = 0;
    while i < intentions.len() {
        let hard_end = (i + size).min(intentions.len());
        let mut end = hard_end;
        loop {
            let wire: Vec<_> = intentions[i..end].iter().map(intention_wire_cell).collect();
            let intentions_bytes = encode_intention_list(&wire).map_err(|e| {
                record_error(SsriError::Unusable(format!("encode intentions: {e:?}")))
            })?;
            if context.len().saturating_add(intentions_bytes.len()) <= SSRI_HANDLE_ARGV_BUDGET {
                let request = HandleRequest {
                    context: context.clone(),
                    intentions: wire,
                };
                match ssri.handle_live(rpc.clone(), binary, &request) {
                    Ok(next) => {
                        let result = decode_handle_result(&next).map_err(&mut record_error)?;
                        if result.context.len() > SSRI_HANDLE_ARGV_BUDGET {
                            return Err(record_error(SsriError::ContextTooLarge));
                        }
                        context = result.context;
                        any_handled = true;
                        handled.extend(intentions[i..end].iter().cloned());
                        if result.assemble == HANDLE_ASSEMBLE_NOW {
                            assemble_now = true;
                        }
                    }
                    Err(error @ SsriError::InvalidHandleResult(_)) => {
                        return Err(record_error(error));
                    }
                    Err(error) => {
                        tracing::warn!(
                            target: "cid_backend",
                            event = "ssri.handle_skipped",
                            fed = end - i,
                            %error,
                        );
                        skipped += end - i;
                        last_error = Some(record_error(error));
                    }
                }
                i = end;
                break;
            }
            if end <= i + 1 {
                // Single Intention still too large with this context — skip it.
                skipped += 1;
                i += 1;
                break;
            }
            end -= 1;
        }
        if assemble_now {
            break;
        }
    }
    Ok(HandleFeed {
        context,
        any_handled,
        assemble_now,
        handled,
        skipped,
        last_error,
    })
}

/// Draft cells for assemble host seeding: fed intentions then Process state.
pub fn draft_cells_for_feed(
    intentions: &[ScannedIntention],
    process: &ResolvedProcess,
) -> Vec<DraftCell> {
    let mut cells: Vec<DraftCell> = intentions.iter().map(intention_draft_cell).collect();
    let live = &process.live_cell;
    cells.push(DraftCell {
        out_point: live.out_point.clone(),
        output: live.output.clone(),
        data: live.data.clone(),
        // Process state is not an Intention: no first-order time to carry.
        confirmation_block_number: 0,
    });
    cells
}

/// Merge resolved Process code + tick CellDeps (CID / Type-ID / static extras).
pub fn draft_cell_deps_for_batch(
    process: &ResolvedProcess,
    tick_cell_deps: &[CellDep],
) -> Vec<CellDep> {
    let mut deps = Vec::with_capacity(tick_cell_deps.len() + 1);
    for dep in tick_cell_deps {
        if !deps
            .iter()
            .any(|d: &CellDep| d.out_point().as_slice() == dep.out_point().as_slice())
        {
            deps.push(dep.clone());
        }
    }
    if let Some(code) = &process.code_cell {
        let dep = CellDep::new_builder()
            .out_point(code.out_point.clone())
            .dep_type(DepType::Code.into())
            .build();
        if let Some(existing) = deps.iter_mut().find(|d| d.out_point() == dep.out_point()) {
            *existing = dep;
        } else {
            deps.push(dep);
        }
    }
    deps
}

pub fn validate_batch_plan(plan: &BatchPlan) -> Result<(), SsriError> {
    // handle_size is the per-call throughput of Process.handle. max_intentions
    // is retained on the wire plan but no longer caps a digest tick.
    if plan.handle_size == 0 {
        return Err(SsriError::Unusable(format!(
            "invalid batch plan max={} handle_size={}",
            plan.max_intentions, plan.handle_size
        )));
    }
    let _ = plan.order;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::host_query::no_rpc;
    use cid_intention_filter::{decode_table, encode_table, Order};
    use cid_process_executor::ExecutorError;

    mod legacy_ssri {
        use crate as cid_backend_core;
        include!("../../../tests/fixtures/legacy_ssri.rs");
    }

    #[test]
    fn failure_labels_are_bounded_and_merge_by_stage_and_reason() {
        let mut counts = SsriFailures::default();
        counts.record(SsriStage::NewContext, &SsriError::MethodNotFound);
        counts.record(SsriStage::Batch, &SsriError::Unusable("vm detail".into()));
        counts.record_invalid_plan();
        let mut worker = SsriFailures::default();
        worker.record(SsriStage::Handle, &SsriError::ContextTooLarge);
        for code in [21, 37, 41, -3] {
            worker.record(SsriStage::Assemble, &SsriError::Incompatible(code));
        }
        counts.merge(&worker);
        counts.merge(&worker);
        assert_eq!(
            counts.iter().collect::<Vec<_>>(),
            [
                ("assemble", "exit_37", 2),
                ("assemble", "exit_41", 2),
                ("assemble", "incompatible", 4),
                ("batch", "invalid_plan", 1),
                ("batch", "unusable", 1),
                ("handle", "context_too_large", 2),
                ("new_context", "method_not_found", 1),
            ]
        );
    }

    #[test]
    fn maps_incompatible_vs_unusable() {
        assert!(matches!(
            map_executor_error(ExecutorError::Incompatible(21)),
            SsriError::Incompatible(21)
        ));
        assert!(matches!(
            map_executor_error(ExecutorError::VmError("x".into())),
            SsriError::Unusable(_)
        ));
        assert!(matches!(
            map_executor_error(ExecutorError::CyclesExceeded),
            SsriError::Unusable(_)
        ));
        assert!(matches!(
            map_executor_error(ExecutorError::InvalidResponse("bad".into())),
            SsriError::Unusable(_)
        ));
    }

    #[test]
    fn empty_binary_is_unusable_not_incompatible() {
        let err = EmbeddedSsri.get_batch_plan(&[]).expect_err("empty binary");
        assert!(matches!(err, SsriError::Unusable(_)));
        let err = EmbeddedSsri
            .assemble(&[0xff; 8], &[], MockHost::new())
            .expect_err("garbage");
        assert!(matches!(err, SsriError::Unusable(_)));
    }

    #[test]
    fn batch_plan_codec_roundtrip_matches_draft() {
        let plan = BatchPlan {
            max_intentions: 50,
            order: Order::Desc,
            handle_size: 5,
        };
        let bytes = encode_table(&plan).unwrap();
        let decoded: BatchPlan = decode_table(&bytes).unwrap();
        assert_eq!(decoded, plan);
        validate_batch_plan(&plan).unwrap();
        validate_batch_plan(&BatchPlan {
            max_intentions: 0,
            order: Order::Asc,
            handle_size: 1,
        })
        .expect("max_intentions no longer caps a tick");
    }

    #[test]
    fn handle_result_requires_exact_table_layout() {
        let result = HandleResult {
            context: vec![0xAA, 0xBB],
            assemble: HANDLE_ASSEMBLE_NOW,
        };
        let bytes = encode_handle_result(&result).unwrap();
        assert_eq!(decode_handle_result(&bytes).unwrap(), result);
        for index in [0, 4, 8, 12] {
            let mut malformed = bytes.clone();
            malformed[index] += 1;
            assert!(decode_handle_result(&malformed).is_err());
        }
        for end in 0..bytes.len() {
            assert!(decode_handle_result(&bytes[..end]).is_err());
        }
        let mut invalid_flag = bytes;
        *invalid_flag.last_mut().unwrap() = 2;
        assert!(decode_handle_result(&invalid_flag).is_err());
    }

    #[test]
    fn opaque_three_field_context_is_not_a_handle_result() {
        #[derive(Serialize)]
        struct Opaque {
            context: Vec<u8>,
            flag: u8,
            extra: u8,
        }
        let bytes = encode_table(&Opaque {
            context: vec![42],
            flag: 1,
            extra: 0,
        })
        .unwrap();
        assert!(decode_handle_result(&bytes).is_err());
    }

    /// Real RISC-V guest via ckb-vm. Ignored locally unless the pinned fixture is
    /// present *and* the test is selected (`--ignored` / `--include-ignored`).
    #[ignore = "requires pinned cid_process_example RISC-V guest; CI builds it; see tests/fixtures/README.md"]
    #[test]
    fn real_example_binary_batch_bounds_and_assemble() {
        use crate::host_query::seed_mock_host_from_live_cells;
        use crate::process::{ProcessEntry, ProcessResolver, ResolvedProcess};
        use crate::rpc::{script_hash32, LiveCell};
        use crate::type_id::{type_id_script, type_id_script_hash, TypeIdIdentity};
        use cid_protocol::{CidArgs, Payload, Script as CidScript};
        use ckb_types::core::ScriptHashType;
        use ckb_types::packed::{Byte32, CellOutput, OutPoint};

        let bin = load_example_binary().unwrap_or_else(|| {
            panic!(
                "cid_process_example missing while the real SSRI guest test was selected. \
                 See tests/fixtures/README.md."
            );
        });
        assert!(
            bin.len() >= 4 && bin[0] == 0x7f && &bin[1..4] == b"ELF",
            "cid_process_example must be a RISC-V ELF (got {} bytes)",
            bin.len()
        );

        let context = EmbeddedSsri
            .new_context(&bin)
            .expect("Process.new_context via ckb-vm");
        let plan = EmbeddedSsri
            .get_batch_plan(&bin)
            .expect("Process.batch via ckb-vm");
        assert_eq!(plan.max_intentions, 4);
        assert_eq!(plan.handle_size, 4);
        assert_eq!(plan.order, Order::Asc);
        validate_batch_plan(&plan).unwrap();

        let state_args = [0xCDu8; 32];
        let code_args = [0xABu8; 32];
        let type_hash = type_id_script_hash(&state_args);
        let code_hash = type_id_script_hash(&code_args);
        let lock = Script::new_builder()
            .code_hash(code_hash.pack())
            .hash_type(ScriptHashType::Type.into())
            .args([[0xC1; 32].as_slice(), &[1]].concat().pack())
            .build();
        let state_type = type_id_script(&state_args);
        let state_out = OutPoint::new_builder()
            .tx_hash(Byte32::from_slice(&[0x77; 32]).unwrap())
            .index(0u32.pack())
            .build();
        let state = LiveCell {
            out_point: state_out.clone(),
            output: CellOutput::new_builder()
                .capacity(500_0000_0000u64.pack())
                .lock(lock)
                .type_(Some(state_type).pack())
                .build(),
            data: vec![],
        };
        let code_out = OutPoint::new_builder()
            .tx_hash(Byte32::from_slice(&[0x42; 32]).unwrap())
            .index(0u32.pack())
            .build();
        let code_cell = LiveCell {
            out_point: code_out,
            output: state.output.clone(),
            data: bin.clone(),
        };
        let entry = ProcessEntry {
            identity_type_hash: type_hash,
            identity: TypeIdIdentity::new(state_args),
            code: TypeIdIdentity::new(code_args),
            ssri_elf_path: None,
        };
        let resolved = ResolvedProcess {
            type_hash,
            live_cell: state,
            binary: bin.clone(),
            code_cell: Some(code_cell.clone()),
        };

        let user = CidScript {
            code_hash: [0x42; 32],
            hash_type: 1,
            args: vec![0xEE],
        };
        let payload = Payload::from_script(&user).unwrap();
        let args = CidArgs::new(type_hash, user, payload);
        let lock_args = args.encode().unwrap();
        let intent_out = OutPoint::new_builder()
            .tx_hash(Byte32::from_slice(&[0x10; 32]).unwrap())
            .index(0u32.pack())
            .build();
        let intent = ScannedIntention {
            out_point: intent_out.clone(),
            capacity: 600_0000_0000,
            type_script: None,
            data: vec![],
            lock_args,
            args,
            lock_code_hash: [0xC1; 32],
            lock_hash_type: ScriptHashType::Type,
            confirmation_block_number: 0,
        };

        let request = HandleRequest {
            context: context.clone(),
            intentions: vec![intention_wire_cell(&intent)],
        };
        assert!(matches!(
            EmbeddedSsri.handle(&bin, &request),
            Err(SsriError::InvalidHandleResult(_))
        ));
        assert!(matches!(
            EmbeddedSsri.handle_live(no_rpc(), &bin, &request),
            Err(SsriError::InvalidHandleResult(_))
        ));

        let mut below_minimum = intent.clone();
        below_minimum.capacity -= 1;
        let after_reject = handle_intentions(
            &legacy_ssri::LegacySsri,
            no_rpc(),
            &bin,
            context.clone(),
            &[intent.clone(), below_minimum],
            plan.handle_size,
            &mut SsriFailures::default(),
        )
        .expect("handle rejects below-minimum without aborting the chunk")
        .context;
        // Accepted intention remains in context; below-minimum is dropped by guest.
        let after_ok = handle_intentions(
            &legacy_ssri::LegacySsri,
            no_rpc(),
            &bin,
            context,
            std::slice::from_ref(&intent),
            plan.handle_size,
            &mut SsriFailures::default(),
        )
        .expect("Process.handle accepts valid Intention")
        .context;
        assert!(
            after_ok.len() >= after_reject.len(),
            "accepted-only context should be at least as large as mixed feed"
        );

        let tip = (0u64, [0xAB; 32]);
        let host = seed_mock_host_from_live_cells(
            &[
                (
                    intent_out,
                    intention_draft_cell(&intent).output,
                    intent.data.clone(),
                ),
                (
                    state_out,
                    resolved.live_cell.output.clone(),
                    resolved.live_cell.data.clone(),
                ),
            ],
            Some(tip),
        );

        let none = EmbeddedSsri
            .assemble(&bin, &[], host.clone())
            .expect("empty context assemble");
        assert!(none.is_none(), "empty context must return assemble none");

        let assembled = EmbeddedSsri
            .assemble(&bin, &after_ok, host.clone())
            .expect("Process.assemble n=1 via ckb-vm")
            .expect("assemble returned a transaction");
        assert_eq!(assembled.outputs.len(), 2, "process recreate + beneficiary");
        assert_eq!(assembled.witnesses.len(), assembled.inputs.len());
        let proc_cap: u64 = assembled.outputs[0].capacity().unpack();
        assert!(
            proc_cap < 500_0000_0000,
            "Process fee deducted from recreate"
        );
        let ben_cap: u64 = assembled.outputs[1].capacity().unpack();
        assert_eq!(ben_cap, 600_0000_0000);

        let mut process_beneficiary = intent;
        process_beneficiary.args.entry.payload = Payload::from_script(&CidScript {
            code_hash,
            hash_type: 1,
            args: vec![],
        })
        .unwrap();
        process_beneficiary.lock_args = process_beneficiary.args.encode().unwrap();
        let bad_ctx = handle_intentions(
            &legacy_ssri::LegacySsri,
            no_rpc(),
            &bin,
            EmbeddedSsri.new_context(&bin).unwrap(),
            std::slice::from_ref(&process_beneficiary),
            plan.handle_size,
            &mut SsriFailures::default(),
        )
        .expect("handle may accept then assemble rejects")
        .context;
        let draft_cell = intention_draft_cell(&process_beneficiary);
        host.insert_cell(draft_cell.out_point, draft_cell.output, draft_cell.data);
        assert!(matches!(
            EmbeddedSsri.assemble(&bin, &bad_ctx, host),
            Ok(None) | Err(SsriError::Incompatible(BENEFICIARY_MISSING))
        ));

        // CI gate greps this exact banner under `--nocapture` (do not weaken).
        eprintln!(
            "real SSRI guest executed: Process.new_context ok Process.batch=(max={},handle={},order={:?}) Process.handle+assemble n=1 ok",
            plan.max_intentions, plan.handle_size, plan.order
        );

        let _ = ProcessResolver::for_entry(entry);
        let _ = script_hash32;
        let _ = code_cell;
        let _ = resolved;
    }

    /// SSRI ELF must come from the Process **code** cell, not divergent state payload.
    #[ignore = "requires pinned cid_process_example RISC-V guest; CI builds it; see tests/fixtures/README.md"]
    #[test]
    fn real_ssri_guest_binds_to_process_code_cell() {
        use crate::process::{ProcessEntry, ProcessResolver};
        use crate::rpc::{LiveCell, Rpc, RpcError, TxStatus};
        use crate::type_id::{type_id_script, type_id_script_hash, TypeIdIdentity};
        use ckb_types::core::{ScriptHashType, TransactionView};
        use ckb_types::packed::{Byte32, CellOutput, OutPoint, Script as PackedScript};
        use ckb_types::prelude::*;

        let bin = load_example_binary().unwrap_or_else(|| {
            panic!(
                "cid_process_example missing while the Process-as-lock bind test was selected. \
                 See tests/fixtures/README.md."
            );
        });

        let state_args = [0xCDu8; 32];
        let code_args = [0xABu8; 32];
        let type_hash = type_id_script_hash(&state_args);
        let code_type_hash = type_id_script_hash(&code_args);
        let lock = PackedScript::new_builder()
            .code_hash(code_type_hash.pack())
            .hash_type(ScriptHashType::Type.into())
            .args([[0xC1; 32].as_slice(), &[1]].concat().pack())
            .build();
        let state_type = type_id_script(&state_args);
        let state = LiveCell {
            out_point: OutPoint::new_builder()
                .tx_hash(Byte32::from_slice(&[0x77; 32]).unwrap())
                .index(0u32.pack())
                .build(),
            output: CellOutput::new_builder()
                .capacity(500_0000_0000u64.pack())
                .lock(lock)
                .type_(Some(state_type).pack())
                .build(),
            data: vec![0x7f, b'E', b'L', b'F', 0xDE, 0xAD],
        };
        let code = LiveCell {
            out_point: OutPoint::new_builder()
                .tx_hash(Byte32::from_slice(&[0x42; 32]).unwrap())
                .index(0u32.pack())
                .build(),
            output: state.output.clone(),
            data: bin.clone(),
        };

        struct OneProcess {
            cell: LiveCell,
        }
        impl Rpc for OneProcess {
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
                Ok(Some(self.cell.clone()))
            }
            fn find_live_cells_by_type_script(
                &self,
                type_script: &PackedScript,
                _: usize,
            ) -> Result<Vec<LiveCell>, RpcError> {
                if self.cell.type_script().as_ref().map(|t| t.as_slice())
                    == Some(type_script.as_slice())
                {
                    Ok(vec![self.cell.clone()])
                } else {
                    Ok(vec![])
                }
            }
            fn dry_run_transaction(&self, _: &TransactionView) -> Result<(), RpcError> {
                Ok(())
            }
            fn submit_transaction(&self, _: &TransactionView) -> Result<Byte32, RpcError> {
                unreachable!()
            }
            fn get_transaction_status(&self, _: &Byte32) -> Result<TxStatus, RpcError> {
                unreachable!()
            }
            fn tip_block_number(&self) -> Result<u64, RpcError> {
                Ok(0)
            }
        }

        impl crate::host_query::HostQueryRpc for OneProcess {
            fn get_live_cell(&self, op: &OutPoint) -> Result<Option<LiveCell>, RpcError> {
                Ok((&self.cell.out_point == op).then(|| self.cell.clone()))
            }

            fn get_block_hash(&self, _: u64) -> Result<Option<[u8; 32]>, RpcError> {
                unreachable!()
            }
            fn get_header_by_number(&self, _: u64) -> Result<Option<Vec<u8>>, RpcError> {
                unreachable!()
            }
            fn get_header(&self, _: &[u8; 32]) -> Result<Option<Vec<u8>>, RpcError> {
                unreachable!()
            }
            fn get_cells_page(
                &self,
                _: &[u8],
                _: u64,
                _: u32,
                _: &[u8],
            ) -> Result<(Vec<crate::host_query::IndexedLiveCell>, Vec<u8>), RpcError> {
                unreachable!()
            }
        }

        let rpc = OneProcess { cell: state };
        let entry = ProcessEntry {
            identity_type_hash: type_hash,
            identity: TypeIdIdentity::new(state_args),
            code: TypeIdIdentity::new(code_args),
            ssri_elf_path: None,
        };
        let mut resolver = ProcessResolver::for_entry(entry);
        resolver.set_tick_process_code(Some(&code));
        let resolved = resolver
            .resolve(
                &rpc,
                &type_hash,
                crate::fee::CidLockIdentity::new([0xC1; 32], ScriptHashType::Type),
            )
            .unwrap()
            .expect("resolved");
        assert_eq!(resolved.binary, bin, "SSRI binary must be code cell ELF");
        let plan = EmbeddedSsri
            .get_batch_plan(&resolved.binary)
            .expect("Process.batch via ckb-vm");
        assert_eq!(plan.max_intentions, 4);
        assert_eq!(plan.handle_size, 4);
    }

    #[test]
    fn handle_returning_oversized_context_ends_round_with_context_too_large() {
        use cid_protocol::{CidArgs, Payload, Script as CidScript};
        use ckb_types::core::ScriptHashType;
        use ckb_types::packed::{Byte32, OutPoint};
        use std::sync::atomic::{AtomicUsize, Ordering};

        struct GrowingContextHost {
            calls: AtomicUsize,
        }
        impl SsriHost for GrowingContextHost {
            fn new_context(&self, _: &[u8]) -> Result<Vec<u8>, SsriError> {
                Ok(Vec::new())
            }
            fn get_batch_plan(&self, _: &[u8]) -> Result<BatchPlan, SsriError> {
                Ok(BatchPlan {
                    max_intentions: 4,
                    order: Order::Asc,
                    handle_size: 1,
                })
            }
            fn handle(&self, _: &[u8], _: &HandleRequest) -> Result<Vec<u8>, SsriError> {
                self.calls.fetch_add(1, Ordering::SeqCst);
                encode_handle_result(&HandleResult {
                    context: vec![0xAA; SSRI_HANDLE_ARGV_BUDGET + 1],
                    assemble: HANDLE_ASSEMBLE_CONTINUE,
                })
            }
            fn assemble(
                &self,
                _: &[u8],
                _: &[u8],
                _: MockHost,
            ) -> Result<Option<AssembledTx>, SsriError> {
                unreachable!("assemble must not run after ContextTooLarge")
            }
        }

        let user = CidScript {
            code_hash: [0x42; 32],
            hash_type: 1,
            args: vec![0x01],
        };
        let args = CidArgs::new(
            [0x11; 32],
            user.clone(),
            Payload::from_script(&user).unwrap(),
        );
        let lock_args = args.encode().unwrap();
        let make_intent = |idx: u32| ScannedIntention {
            out_point: OutPoint::new_builder()
                .tx_hash(Byte32::from_slice(&[0x22; 32]).unwrap())
                .index(idx.pack())
                .build(),
            capacity: 200_0000_0000,
            type_script: None,
            data: vec![],
            lock_args: lock_args.clone(),
            args: args.clone(),
            lock_code_hash: [0xC1; 32],
            lock_hash_type: ScriptHashType::Type,
            confirmation_block_number: 100,
        };

        let host = GrowingContextHost {
            calls: AtomicUsize::new(0),
        };
        let mut failures = SsriFailures::default();
        let err = handle_intentions(
            &host,
            no_rpc(),
            &[],
            vec![],
            &[make_intent(0), make_intent(1)],
            1,
            &mut failures,
        )
        .expect_err("oversized context returned by handle must abort with ContextTooLarge");
        assert_eq!(err, SsriError::ContextTooLarge);
        assert_eq!(
            failures.iter().collect::<Vec<_>>(),
            [("handle", "context_too_large", 1)]
        );
        assert_eq!(
            host.calls.load(Ordering::SeqCst),
            1,
            "must stop immediately without feeding remaining chunks"
        );
    }

    fn load_example_binary() -> Option<Vec<u8>> {
        if let Ok(p) = std::env::var("CID_PROCESS_EXAMPLE_PATH") {
            return std::fs::read(p).ok();
        }
        let here = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"));
        let candidates = [
            here.join("../../tests/fixtures/cid_process_example"),
            here.join("../tests/fixtures/cid_process_example"),
        ];
        for p in candidates {
            if p.exists() {
                return std::fs::read(p).ok();
            }
        }
        None
    }
}
