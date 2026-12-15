use crate::host_query::{seed_host_for_batch, HostQueryRpc, RpcHostQuery};
use crate::process::ResolvedProcess;
use crate::scan::ScannedIntention;
use cid_intention_filter::{
    decode_table, encode_table, BatchPlan, HandleRequest, IntentionCell, Order,
};
use cid_process_executor::{AssembledTx, DraftCell, ExecutorError, MockHost, ProcessExecutor};
use ckb_types::core::DepType;
use ckb_types::packed::{CellDep, Script};
use ckb_types::prelude::*;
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

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SsriError {
    MethodNotFound,
    Incompatible(i8),
    Unusable(String),
}

impl fmt::Display for SsriError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SsriError::MethodNotFound => write!(f, "ssri method not found"),
            SsriError::Incompatible(c) => write!(f, "ssri incompatible exit {c}"),
            SsriError::Unusable(m) => write!(f, "ssri unusable: {m}"),
        }
    }
}

impl std::error::Error for SsriError {}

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
        ProcessExecutor::new(binary.to_vec())
            .handle(request)
            .map_err(map_executor_error)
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
        _draft_cells: &[DraftCell],
        _tip: u64,
    ) -> Result<Option<AssembledTx>, SsriError>
    where
        R: HostQueryRpc + Send + Sync + 'static,
    {
        ProcessExecutor::new(binary.to_vec())
            .assemble(context, RpcHostQuery::new(rpc))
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
    )
}

pub(crate) fn intention_wire_cell(intent: &ScannedIntention) -> IntentionCell {
    let draft = intention_draft_cell(intent);
    IntentionCell {
        out_point: draft.out_point.as_slice().to_vec(),
        output: draft.output.as_slice().to_vec(),
        data: draft.data,
    }
}

/// Feed intentions through `Process.handle` in chunks of `handle_size`.
pub(crate) fn handle_intentions(
    ssri: &impl SsriHost,
    binary: &[u8],
    mut context: Vec<u8>,
    intentions: &[ScannedIntention],
    handle_size: u32,
) -> Result<Vec<u8>, SsriError> {
    if handle_size == 0 {
        return Err(SsriError::Unusable("handle_size is 0".into()));
    }
    let size = handle_size as usize;
    for chunk in intentions.chunks(size) {
        let request = HandleRequest {
            context,
            intentions: chunk.iter().map(intention_wire_cell).collect(),
        };
        context = ssri.handle(binary, &request)?;
    }
    Ok(context)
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
    if plan.max_intentions == 0 || plan.handle_size == 0 {
        return Err(SsriError::Unusable(format!(
            "invalid batch plan max={} handle_size={}",
            plan.max_intentions, plan.handle_size
        )));
    }
    if plan.handle_size > plan.max_intentions {
        return Err(SsriError::Unusable(format!(
            "handle_size {} > max_intentions {}",
            plan.handle_size, plan.max_intentions
        )));
    }
    let _ = plan.order;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use cid_process_executor::ExecutorError;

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
        let err = EmbeddedSsri
            .get_batch_plan(&[])
            .expect_err("empty binary");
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
        assert!(validate_batch_plan(&BatchPlan {
            max_intentions: 0,
            order: Order::Asc,
            handle_size: 1,
        })
        .is_err());
    }
}
