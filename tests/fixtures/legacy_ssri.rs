// The pinned 9259c677 example returns opaque context, even when its bytes
// happen to resemble a HandleResult. Wrap it unconditionally in fixture tests.
use cid_backend_core::host_query::{HostQueryRpc, RpcHostQuery};
use cid_backend_core::ssri::{
    encode_handle_result, map_executor_error, EmbeddedSsri, HandleResult, SsriError, SsriHost,
    HANDLE_ASSEMBLE_CONTINUE,
};
use cid_intention_filter::{BatchPlan, HandleRequest};
use cid_process_executor::{AssembledTx, DraftCell, MockHost, ProcessExecutor};
use std::sync::Arc;

pub struct LegacySsri;

fn wrap(context: Vec<u8>) -> Result<Vec<u8>, SsriError> {
    encode_handle_result(&HandleResult {
        context,
        assemble: HANDLE_ASSEMBLE_CONTINUE,
    })
}

impl SsriHost for LegacySsri {
    fn new_context(&self, binary: &[u8]) -> Result<Vec<u8>, SsriError> {
        EmbeddedSsri.new_context(binary)
    }

    fn get_batch_plan(&self, binary: &[u8]) -> Result<BatchPlan, SsriError> {
        EmbeddedSsri.get_batch_plan(binary)
    }

    fn handle(&self, binary: &[u8], request: &HandleRequest) -> Result<Vec<u8>, SsriError> {
        wrap(
            ProcessExecutor::new(binary.to_vec())
                .handle(request)
                .map_err(map_executor_error)?,
        )
    }

    fn handle_live<R: HostQueryRpc + Send + Sync + 'static>(
        &self,
        rpc: Arc<R>,
        binary: &[u8],
        request: &HandleRequest,
    ) -> Result<Vec<u8>, SsriError> {
        wrap(
            ProcessExecutor::new(binary.to_vec())
                .handle_with_host(request, RpcHostQuery::new(rpc))
                .map_err(map_executor_error)?,
        )
    }

    fn assemble(
        &self,
        binary: &[u8],
        context: &[u8],
        host: MockHost,
    ) -> Result<Option<AssembledTx>, SsriError> {
        EmbeddedSsri.assemble(binary, context, host)
    }

    fn assemble_live<R: HostQueryRpc + Send + Sync + 'static>(
        &self,
        rpc: Arc<R>,
        binary: &[u8],
        context: &[u8],
        draft_cells: &[DraftCell],
        tip: u64,
    ) -> Result<Option<AssembledTx>, SsriError> {
        EmbeddedSsri.assemble_live(rpc, binary, context, draft_cells, tip)
    }
}
