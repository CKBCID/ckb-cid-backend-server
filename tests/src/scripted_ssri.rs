use std::sync::{Arc, Mutex};

use cid_backend_core::ssri::{encode_handle_result, SsriError, SsriHost, HANDLE_ASSEMBLE_CONTINUE};
use cid_backend_core::type_id::TYPE_ID_CODE_HASH;
use cid_intention_filter::{
    decode_table, encode_table, BatchPlan, HandleRequest, IntentionCell, Order,
};
use cid_process_executor::host_query::{Script as HqScript, ScriptType};
use cid_process_executor::{AssembledTx, HostCell, HostQuery, MockHost, SearchKey};
use cid_protocol::CidArgs;
use ckb_types::core::ScriptHashType;
use ckb_types::packed::{CellInput, CellOutput, OutPoint, RawTransaction, Script, Transaction};
use ckb_types::prelude::*;
use serde::{Deserialize, Serialize};

type AssemblyErrorScript = Box<dyn Fn(&[OutPoint], &MockHost) -> Option<i8> + Send + Sync>;

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct ScriptContext {
    #[serde(with = "serde_molecule::dynvec_serde")]
    intentions: Vec<IntentionCell>,
}

pub struct ScriptedSsri {
    pub filter_requests: Mutex<Vec<Vec<u8>>>,
    failed_handle: Option<OutPoint>,
    intention_errors: Vec<(OutPoint, i8, Option<u64>)>,
    pair_error: Option<(OutPoint, i8)>,
    assembly_error: Option<AssemblyErrorScript>,
    skipped_intentions: Vec<OutPoint>,
    additional_input: Mutex<Option<(OutPoint, Option<OutPoint>)>>,
    pub bounds: (u32, u32),
    pub mode: Mode,
    pub seen_binaries: Mutex<Vec<Vec<u8>>>,
    assemble_on_handle: Option<usize>,
    assemble_value: u8,
    pub handle_calls: Arc<Mutex<usize>>,
    pub assemble_calls: Mutex<usize>,
}

pub enum Mode {
    MimicExample,
    AssembleNone,
    AlwaysIncompatible(i8),
    Unusable,
    FixedBeneficiary(u64),
}

impl ScriptedSsri {
    fn base(bounds: (u32, u32), mode: Mode) -> Self {
        Self {
            filter_requests: Mutex::new(Vec::new()),
            failed_handle: None,
            intention_errors: Vec::new(),
            pair_error: None,
            assembly_error: None,
            skipped_intentions: Vec::new(),
            additional_input: Mutex::new(None),
            bounds,
            mode,
            seen_binaries: Mutex::new(Vec::new()),
            assemble_on_handle: None,
            assemble_value: HANDLE_ASSEMBLE_CONTINUE,
            handle_calls: Arc::default(),
            assemble_calls: Mutex::new(0),
        }
    }

    /// Return `assemble` on the Nth successful handle call (1-based).
    pub fn with_assemble_on_handle(mut self, call: usize, assemble: u8) -> Self {
        self.assemble_on_handle = Some(call);
        self.assemble_value = assemble;
        self
    }

    pub fn mimic(bounds: (u32, u32)) -> Self {
        Self::base(bounds, Mode::MimicExample)
    }

    pub fn incompatible(code: i8) -> Self {
        Self::base((1, 4), Mode::AlwaysIncompatible(code))
    }

    pub fn unusable() -> Self {
        Self::base((1, 4), Mode::Unusable)
    }

    pub fn fixed_beneficiary(bounds: (u32, u32), capacity: u64) -> Self {
        Self::base(bounds, Mode::FixedBeneficiary(capacity))
    }

    pub fn with_filter(
        self,
        _filter: impl FnMut(usize) -> Result<Vec<i8>, SsriError> + Send + 'static,
    ) -> Self {
        // Filter auto-refund removed; keep API for test call sites.
        self
    }

    /// Feed single-cell chunks and fail only the call containing this outpoint.
    pub fn with_failed_handle(mut self, op: OutPoint) -> Self {
        self.failed_handle = Some(op);
        self
    }

    pub fn with_intention_error(mut self, op: OutPoint, code: i8) -> Self {
        self.intention_errors.push((op, code, None));
        self
    }

    pub fn with_pair_error(mut self, op: OutPoint, code: i8) -> Self {
        self.pair_error = Some((op, code));
        self
    }

    pub fn with_assembly_error(
        mut self,
        error: impl Fn(&[OutPoint], &MockHost) -> Option<i8> + Send + Sync + 'static,
    ) -> Self {
        self.assembly_error = Some(Box::new(error));
        self
    }

    pub fn with_intention_error_at_state_capacity(
        mut self,
        op: OutPoint,
        code: i8,
        cap: u64,
    ) -> Self {
        self.intention_errors.push((op, code, Some(cap)));
        self
    }

    /// Assemble leaves this Intention unspent — models a Process that picks a
    /// subset at settlement (grill 8.15 same-lock limit).
    pub fn with_skipped_intention(mut self, op: OutPoint) -> Self {
        self.skipped_intentions.push(op);
        self
    }

    pub fn with_added_input(self, op: OutPoint) -> Self {
        self.set_added_input(op);
        self
    }

    pub fn set_added_input(&self, op: OutPoint) {
        *self.additional_input.lock().unwrap() = Some((op, None));
    }

    pub fn with_added_input_for(self, intention: OutPoint, input: OutPoint) -> Self {
        *self.additional_input.lock().unwrap() = Some((input, Some(intention)));
        self
    }

    fn note_binary(&self, binary: &[u8]) {
        self.seen_binaries.lock().unwrap().push(binary.to_vec());
    }
}

impl SsriHost for ScriptedSsri {
    fn new_context(&self, binary: &[u8]) -> Result<Vec<u8>, SsriError> {
        self.note_binary(binary);
        match &self.mode {
            Mode::Unusable => Err(SsriError::Unusable("scripted".into())),
            _ => encode_table(&ScriptContext::default())
                .map_err(|e| SsriError::Unusable(format!("context: {e}"))),
        }
    }

    fn get_batch_plan(&self, binary: &[u8]) -> Result<BatchPlan, SsriError> {
        self.note_binary(binary);
        match &self.mode {
            Mode::Unusable => Err(SsriError::Unusable("scripted".into())),
            _ => Ok(BatchPlan {
                max_intentions: self.bounds.1.max(1),
                order: Order::Asc,
                handle_size: if self.failed_handle.is_some() {
                    1
                } else {
                    self.bounds.1.max(1)
                },
            }),
        }
    }

    fn handle(&self, binary: &[u8], request: &HandleRequest) -> Result<Vec<u8>, SsriError> {
        self.note_binary(binary);
        self.filter_requests
            .lock()
            .unwrap()
            .push(encode_table(request).unwrap_or_default());
        if let Some(op) = &self.failed_handle {
            if request
                .intentions
                .iter()
                .any(|cell| cell.out_point == op.as_slice())
            {
                return Err(SsriError::Unusable("scripted handle failure".into()));
            }
        }
        let mut ctx: ScriptContext = if request.context.is_empty() {
            ScriptContext::default()
        } else {
            decode_table(&request.context).map_err(|e| SsriError::Unusable(format!("{e}")))?
        };
        // Engine: Process picks — scripted host accepts all fed cells.
        ctx.intentions.extend(request.intentions.iter().cloned());
        let context = encode_table(&ctx).map_err(|e| SsriError::Unusable(format!("{e}")))?;
        let mut calls = self.handle_calls.lock().unwrap();
        *calls += 1;
        let assemble = if self.assemble_on_handle == Some(*calls) {
            self.assemble_value
        } else {
            HANDLE_ASSEMBLE_CONTINUE
        };
        encode_handle_result(&cid_backend_core::HandleResult { context, assemble })
    }

    fn assemble(
        &self,
        binary: &[u8],
        context: &[u8],
        host: MockHost,
    ) -> Result<Option<AssembledTx>, SsriError> {
        self.note_binary(binary);
        *self.assemble_calls.lock().unwrap() += 1;
        let ctx: ScriptContext = if context.is_empty() {
            ScriptContext::default()
        } else {
            decode_table(context).map_err(|e| SsriError::Unusable(format!("{e}")))?
        };
        if ctx.intentions.is_empty() {
            return Ok(None);
        }

        let process_op = find_process_out_point(&host)?;
        // Intentions first, Process state last — matches prior draft ordering
        // used by vertical tests and funding-guard input walks.
        let mut inputs = Vec::with_capacity(ctx.intentions.len() + 1);
        for cell in &ctx.intentions {
            let op = OutPoint::from_slice(&cell.out_point)
                .map_err(|e| SsriError::Unusable(format!("out_point: {e:?}")))?;
            if self.skipped_intentions.contains(&op) {
                continue;
            }
            inputs.push(CellInput::new_builder().previous_output(op).build());
        }
        if inputs.is_empty() {
            return Ok(None);
        }
        inputs.push(
            CellInput::new_builder()
                .previous_output(process_op.clone())
                .build(),
        );
        let draft = Transaction::new_builder()
            .raw(RawTransaction::new_builder().inputs(inputs.pack()).build())
            .build();
        let draft_tx = draft.as_slice().to_vec();

        if self.assembly_error.is_some()
            || !self.intention_errors.is_empty()
            || self.pair_error.is_some()
        {
            let inputs: Vec<_> = draft
                .raw()
                .inputs()
                .into_iter()
                .map(|input| input.previous_output())
                .collect();
            if let Some(code) = self
                .assembly_error
                .as_ref()
                .and_then(|error| error(&inputs, &host))
            {
                return Err(SsriError::Incompatible(code));
            }
            if let Some((op, code)) = &self.pair_error {
                if inputs.len() == 3 && inputs.contains(op) {
                    return Err(SsriError::Incompatible(*code));
                }
            }
            for op in &inputs {
                for (bad, code, state_cap) in &self.intention_errors {
                    if bad == op
                        && state_cap.is_none_or(|cap| {
                            inputs.iter().any(|input| {
                                host.get_cell(input.as_slice()).is_some_and(|cell| {
                                    let capacity: u64 = cell.output.capacity().unpack();
                                    is_process_state(&cell) && capacity == cap
                                })
                            })
                        })
                    {
                        return Err(SsriError::Incompatible(*code));
                    }
                }
            }
        }
        match &self.mode {
            Mode::AlwaysIncompatible(c) => Err(SsriError::Incompatible(*c)),
            Mode::Unusable => Err(SsriError::Unusable("scripted".into())),
            Mode::AssembleNone => Ok(None),
            Mode::MimicExample => {
                let assembled = mimic_assemble(&draft_tx, host, None)?;
                let Some((op, intention)) = &*self.additional_input.lock().unwrap() else {
                    return Ok(Some(assembled));
                };
                let tx = Transaction::from_slice(assembled.as_molecule_bytes()).unwrap();
                let mut inputs: Vec<_> = tx.raw().inputs().into_iter().collect();
                if intention.as_ref().is_some_and(|intention| {
                    !inputs
                        .iter()
                        .any(|input| &input.previous_output() == intention)
                }) {
                    return Ok(Some(assembled));
                }
                inputs.push(CellInput::new_builder().previous_output(op.clone()).build());
                let mut witnesses: Vec<_> = tx.witnesses().into_iter().collect();
                witnesses.push(Default::default());
                let raw = tx.raw().as_builder().inputs(inputs.pack()).build();
                let tx = tx.as_builder().raw(raw).witnesses(witnesses.pack()).build();
                AssembledTx::from_bytes(tx.as_slice())
                    .map(Some)
                    .map_err(|error| SsriError::Unusable(error.to_string()))
            }
            Mode::FixedBeneficiary(cap) => mimic_assemble(&draft_tx, host, Some(*cap)).map(Some),
        }
    }
}

fn find_process_out_point(host: &MockHost) -> Result<OutPoint, SsriError> {
    let key = SearchKey {
        script: HqScript {
            code_hash: TYPE_ID_CODE_HASH,
            hash_type: 1,
            args: vec![],
        },
        script_type: ScriptType::Type,
        script_search_mode: None,
        filter: None,
        with_data: Some(true),
        group_by_transaction: None,
    };
    let key_bytes =
        serde_molecule::to_vec(&key, false).map_err(|e| SsriError::Unusable(format!("{e}")))?;
    let page = HostQuery::get_cells(host, &key_bytes, 0, 16, &[])
        .map_err(|e| SsriError::Unusable(format!("get_cells: {e:?}")))?;
    let pag: cid_process_executor::Pagination = serde_molecule::from_slice(&page, false)
        .map_err(|e| SsriError::Unusable(format!("{e}")))?;
    for obj in pag.objects {
        let op = OutPoint::new_builder()
            .tx_hash(obj.out_point.tx_hash.pack())
            .index(obj.out_point.index.pack())
            .build();
        if host
            .get_cell(op.as_slice())
            .is_some_and(|cell| is_process_state(&cell))
        {
            return Ok(op);
        }
    }
    Err(SsriError::Unusable("no process state in host".into()))
}

fn is_process_state(cell: &HostCell) -> bool {
    cell.output
        .type_()
        .to_opt()
        .map(|ts| {
            let code: [u8; 32] = ts.code_hash().unpack();
            code == TYPE_ID_CODE_HASH
                && matches!(
                    ScriptHashType::try_from(ts.hash_type()),
                    Ok(ScriptHashType::Type)
                )
        })
        .unwrap_or(false)
}

fn beneficiary_output(
    cell: &HostCell,
    fixed_cap: Option<u64>,
) -> Result<(CellOutput, Vec<u8>), SsriError> {
    let lock_args: Vec<u8> = cell.output.lock().args().unpack();
    let args =
        CidArgs::decode(&lock_args).map_err(|e| SsriError::Unusable(format!("cid args: {e:?}")))?;
    let user = args.entry.user_lock;
    let lock = Script::new_builder()
        .code_hash(user.code_hash.pack())
        .hash_type(user.hash_type.into())
        .args(user.args.pack())
        .build();
    let cap = fixed_cap.unwrap_or(cell.output.capacity().unpack());
    let mut builder = CellOutput::new_builder().capacity(cap.pack()).lock(lock);
    if let Some(ts) = cell.output.type_().to_opt() {
        builder = builder.type_(Some(ts).pack());
    }
    Ok((builder.build(), cell.data.clone()))
}

fn mimic_assemble(
    draft_tx: &[u8],
    host: MockHost,
    fixed_cap: Option<u64>,
) -> Result<AssembledTx, SsriError> {
    let draft = Transaction::from_slice(draft_tx)
        .map_err(|e| SsriError::Unusable(format!("draft: {e:?}")))?;
    let mut inputs = Vec::new();
    let mut beneficiary_outputs = Vec::new();
    let mut beneficiary_data = Vec::new();
    let mut process_out: Option<(CellOutput, Vec<u8>)> = None;

    for input in draft.raw().inputs().into_iter() {
        let op = input.previous_output();
        let cell = host
            .get_cell(op.as_slice())
            .ok_or_else(|| SsriError::Unusable("missing host cell".into()))?;
        inputs.push(input);
        if is_process_state(&cell) {
            process_out = Some((cell.output.clone(), cell.data.clone()));
        } else {
            let (out, data) = beneficiary_output(&cell, fixed_cap)?;
            beneficiary_outputs.push(out);
            beneficiary_data.push(data);
        }
    }

    let (proc_out, proc_data) =
        process_out.ok_or_else(|| SsriError::Unusable("no process input in draft".into()))?;

    let mut outputs = vec![proc_out];
    let mut outputs_data = vec![proc_data];
    outputs.extend(beneficiary_outputs);
    outputs_data.extend(beneficiary_data);

    let witnesses: Vec<ckb_types::packed::Bytes> =
        (0..inputs.len()).map(|_| Default::default()).collect();
    let bytes = Transaction::new_builder()
        .raw(
            RawTransaction::new_builder()
                .version(draft.raw().version())
                .cell_deps(draft.raw().cell_deps())
                .header_deps(draft.raw().header_deps())
                .inputs(inputs.pack())
                .outputs(outputs.pack())
                .outputs_data(outputs_data.iter().map(|d| d.as_slice().pack()).pack())
                .build(),
        )
        .witnesses(witnesses.pack())
        .build()
        .as_slice()
        .to_vec();
    AssembledTx::from_bytes(&bytes).map_err(|e| SsriError::Unusable(format!("{e:?}")))
}
