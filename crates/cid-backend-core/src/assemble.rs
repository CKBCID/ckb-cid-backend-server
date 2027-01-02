use crate::fee::{
    allocate_refund_fee_cuts, cell_occupied_capacity, process_min_capacity, refund_fee_budget,
    required_fee, tx_size_in_block, with_capacity, FeeGuard, RefundFeeMode,
};
use crate::host_query::HostQueryRpc;
use crate::process::ResolvedProcess;
use crate::rpc::{script_hash32, RpcError};
use crate::scan::ScannedIntention;
use cid_process_example_policy::fee_from_tx_molecule_len;
use cid_process_executor::AssembledTx;
use ckb_types::core::TransactionView;
use ckb_types::packed::{Byte32, CellDep, CellInput, CellOutput, Script, Transaction};
use ckb_types::prelude::*;
use std::fmt;

#[derive(Clone, Debug)]
pub struct ExecutionSkeleton {
    pub tx: TransactionView,
    /// Always `None` for passthrough `Process.assemble` (guest owns fee/capacity).
    pub fee_guard: Option<FeeGuard>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AssembleError {
    CapacityShortfall { inputs: u64, outputs: u64 },
    RefundUnbuildable(String),
    RefundFeeUnaffordable { fee: u64, budget: u64 },
    InvalidAssembled(String),
    SizeLimit { size: usize, max: usize },
}

impl fmt::Display for AssembleError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            AssembleError::CapacityShortfall { inputs, outputs } => {
                write!(f, "capacity shortfall in={inputs} out={outputs}")
            }
            AssembleError::RefundUnbuildable(m) => write!(f, "refund unbuildable: {m}"),
            AssembleError::RefundFeeUnaffordable { fee, budget } => {
                write!(f, "refund fee {fee} exceeds capacity budget {budget}")
            }
            AssembleError::InvalidAssembled(m) => write!(f, "invalid assembled tx: {m}"),
            AssembleError::SizeLimit { size, max } => {
                write!(f, "assembled tx size {size} exceeds max {max}")
            }
        }
    }
}

impl std::error::Error for AssembleError {}

fn cell_input(op: &ckb_types::packed::OutPoint) -> CellInput {
    CellInput::new_builder()
        .previous_output(op.clone())
        .since(0u64.pack())
        .build()
}

fn sum_output_capacity(outputs: &[CellOutput]) -> u64 {
    outputs
        .iter()
        .map(|o| {
            let c: u64 = o.capacity().unpack();
            c
        })
        .sum()
}

/// Parse `Process.assemble` molecule bytes into a skeleton **without** rewriting
/// any field (byte-equal to [`AssembledTx::as_molecule_bytes`]).
pub fn execution_from_assembled(
    assembled: &AssembledTx,
) -> Result<ExecutionSkeleton, AssembleError> {
    let bytes = assembled.as_molecule_bytes();
    let packed = ckb_types::packed::Transaction::from_slice(bytes)
        .map_err(|e| AssembleError::InvalidAssembled(format!("{e:?}")))?;
    let tx: TransactionView = packed.into_view();
    if tx.data().as_slice() != bytes {
        return Err(AssembleError::InvalidAssembled(
            "transaction view bytes diverge from assembled molecule".into(),
        ));
    }
    Ok(ExecutionSkeleton {
        tx,
        fee_guard: None,
    })
}

fn input_out_points(assembled: &AssembledTx) -> Vec<ckb_types::packed::OutPoint> {
    assembled
        .inputs
        .iter()
        .map(|i| i.previous_output())
        .collect()
}

/// Structural checks before submit.
///
/// Engine rule: assemble may spend all, some, or none of the fed Intentions.
/// Spent Intention inputs must be a subset of `fed`; Process state must be
/// spent when present among inputs; TYPE_ID recreate is required when the
/// Process state is an input.
pub fn validate_assembled_tx(
    assembled: &AssembledTx,
    fed: &[ScannedIntention],
    process: &ResolvedProcess,
    max_size: usize,
) -> Result<(), AssembleError> {
    let size = assembled.as_molecule_bytes().len();
    if size > max_size {
        return Err(AssembleError::SizeLimit {
            size,
            max: max_size,
        });
    }

    // Process.assemble emits one witness per input; backend fills nothing.
    if assembled.witnesses.len() != assembled.inputs.len() {
        return Err(AssembleError::InvalidAssembled(format!(
            "witness count {} != input count {} (backend must not fill witnesses)",
            assembled.witnesses.len(),
            assembled.inputs.len()
        )));
    }

    let inputs = input_out_points(assembled);
    let spends_process = inputs
        .iter()
        .any(|op| op.as_slice() == process.live_cell.out_point.as_slice());
    if spends_process {
        let proc_lock = process.live_cell.lock();
        let has_process_recreate = assembled.outputs.iter().any(|out| {
            let type_ok = out
                .type_()
                .to_opt()
                .map(|t| script_hash32(&t) == process.type_hash)
                .unwrap_or(false);
            if !type_ok {
                return false;
            }
            out.lock().as_slice() == proc_lock.as_slice()
        });
        if !has_process_recreate {
            return Err(AssembleError::InvalidAssembled(
                "missing process recreate output with matching TYPE_ID type hash and lock".into(),
            ));
        }
    }

    // Intention inputs that appear must have been fed this round; unspent fed
    // Intentions are allowed (Process may select a subset). Extra non-intention
    // funding and unfed Intention smuggling are checked by prepare_execution.
    //
    // Grill 8.15: discovery keeps lock-identical Intentions, so two of them can
    // reach handle. CID allows at most one input per complete lock script — two
    // merge into a single lock group and the digest rule (1 in / 0 out) can
    // never pass — so a guest that spends both is rejected here, before dry-run.
    let mut spent_fed: Vec<&ScannedIntention> = Vec::new();
    for op in &inputs {
        let Some(item) = fed
            .iter()
            .find(|item| item.out_point.as_slice() == op.as_slice())
        else {
            continue;
        };
        if spent_fed
            .iter()
            .any(|seen| seen.lock_group_key() == item.lock_group_key())
        {
            return Err(AssembleError::InvalidAssembled(format!(
                "two spent Intentions share one CID lock group (out_point {op:?})"
            )));
        }
        spent_fed.push(item);
    }

    Ok(())
}

/// Why a spent Intention's creating-block header dep could not be attached.
#[derive(Debug)]
pub enum HeaderDepError {
    /// The block-hash lookup failed (transient RPC problem).
    Lookup(RpcError),
    /// The node does not know a block at that height.
    Missing { number: u64 },
    /// The assembled transaction could not be rebuilt.
    Invalid(String),
}

impl fmt::Display for HeaderDepError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            HeaderDepError::Lookup(e) => write!(f, "header dep block hash lookup: {e}"),
            HeaderDepError::Missing { number } => {
                write!(f, "no block hash for confirmation height {number}")
            }
            HeaderDepError::Invalid(m) => write!(f, "rebuild with header deps: {m}"),
        }
    }
}

impl std::error::Error for HeaderDepError {}

/// Attach the creating-block header dep of every spent fed Intention input.
///
/// `Process.assemble` cannot know the block hashes of the cells it spends, but
/// an on-chain lock may need them: the orderbook lock reads a first order's
/// confirmation height with `load_header(index, Source::Input)`, which only
/// resolves when that input's creating-block hash is in `header_deps`. Without
/// this, every settlement that spends a fresh order fails verification with
/// `ReadFailed`.
///
/// Duplicates are dropped and order is preserved. Call this **before**
/// `adjust_fee_after_merged_cell_deps` so the fee covers the grown transaction.
pub fn with_confirmation_header_deps(
    assembled: &AssembledTx,
    fed: &[ScannedIntention],
    rpc: &impl HostQueryRpc,
) -> Result<AssembledTx, HeaderDepError> {
    let tx = Transaction::from_slice(assembled.as_molecule_bytes())
        .map_err(|e| HeaderDepError::Invalid(format!("{e:?}")))?;
    let raw = tx.raw();
    let mut header_deps: Vec<Byte32> = raw.header_deps().into_iter().collect();
    let original_len = header_deps.len();
    let mut hashes_by_height = std::collections::HashMap::new();

    for input in &assembled.inputs {
        let op = input.previous_output();
        let Some(item) = fed
            .iter()
            .find(|item| item.out_point.as_slice() == op.as_slice())
        else {
            continue;
        };
        let number = item.confirmation_block_number;
        let hash = if let Some(hash) = hashes_by_height.get(&number).copied() {
            hash
        } else {
            let hash = rpc
                .get_block_hash(number)
                .map_err(HeaderDepError::Lookup)?
                .ok_or(HeaderDepError::Missing { number })?;
            hashes_by_height.insert(number, hash);
            hash
        };
        if header_deps.iter().any(|d| d.as_slice() == hash.as_slice()) {
            continue;
        }
        header_deps.push(
            Byte32::from_slice(hash.as_slice())
                .map_err(|e| HeaderDepError::Invalid(format!("{e:?}")))?,
        );
    }

    if header_deps.len() == original_len {
        return Ok(assembled.clone());
    }
    let raw = raw.as_builder().header_deps(header_deps.pack()).build();
    let tx = tx.as_builder().raw(raw).build();
    AssembledTx::from_bytes(tx.as_slice()).map_err(|e| HeaderDepError::Invalid(format!("{e:?}")))
}

/// Cover only the remaining final-size fee from a spent Process state.
/// Input capacity includes every selected intention and verified funding input.
/// Changing a fixed-width capacity preserves size, so a second pass is a no-op.
pub fn adjust_fee_after_merged_cell_deps(
    assembled: &AssembledTx,
    process: &ResolvedProcess,
    input_capacity: u128,
) -> Result<AssembledTx, AssembleError> {
    let process_op = &process.live_cell.out_point;
    let spends_process = assembled
        .inputs
        .iter()
        .any(|i| i.previous_output().as_slice() == process_op.as_slice());
    if !spends_process {
        return Ok(assembled.clone());
    }

    let required = fee_from_tx_molecule_len(assembled.as_molecule_bytes().len() as u64);
    let output_capacity: u128 = assembled
        .outputs
        .iter()
        .map(|output| {
            let capacity: u64 = output.capacity().unpack();
            u128::from(capacity)
        })
        .sum();
    let paid = input_capacity.checked_sub(output_capacity).ok_or_else(|| {
        AssembleError::InvalidAssembled("output capacity exceeds input capacity".into())
    })?;
    if paid >= u128::from(required) {
        return Ok(assembled.clone());
    }
    let deficit = required - paid as u64;
    let proc_lock = process.live_cell.lock();

    let idx = assembled
        .outputs
        .iter()
        .position(|out| {
            let type_ok = out
                .type_()
                .to_opt()
                .map(|t| script_hash32(&t) == process.type_hash)
                .unwrap_or(false);
            type_ok && out.lock().as_slice() == proc_lock.as_slice()
        })
        .ok_or_else(|| {
            AssembleError::InvalidAssembled(
                "missing process recreate output with matching TYPE_ID type hash and lock".into(),
            )
        })?;

    let recreate = &assembled.outputs[idx];
    let recreate_cap: u64 = recreate.capacity().unpack();
    let data = assembled
        .outputs_data
        .get(idx)
        .map(|d| d.as_slice())
        .unwrap_or(&[]);
    let min_cap = process_min_capacity(recreate, data).ok_or_else(|| {
        AssembleError::InvalidAssembled("process recreate occupied capacity overflow".into())
    })?;

    let new_cap = recreate_cap.checked_sub(deficit).ok_or_else(|| {
        AssembleError::InvalidAssembled(format!(
            "fee after cell_deps merge underflows recreate (need {deficit}, have {recreate_cap})"
        ))
    })?;
    if new_cap < min_cap {
        return Err(AssembleError::InvalidAssembled(format!(
            "fee after cell_deps merge leaves recreate below occupied ({new_cap} < {min_cap})"
        )));
    }

    let mut outputs = assembled.outputs.clone();
    outputs[idx] = with_capacity(&outputs[idx], new_cap);
    let tx = Transaction::from_slice(assembled.as_molecule_bytes())
        .map_err(|e| AssembleError::InvalidAssembled(format!("{e:?}")))?;
    let raw = tx.raw().as_builder().outputs(outputs.pack()).build();
    let tx = tx.as_builder().raw(raw).build();
    AssembledTx::from_bytes(tx.as_slice()).map_err(|e| {
        AssembleError::InvalidAssembled(format!("rebuild after cell_deps fee adjust: {e}"))
    })
}

fn finish(
    inputs: Vec<CellInput>,
    input_capacity: u64,
    outputs: Vec<CellOutput>,
    outputs_data: Vec<Vec<u8>>,
    extra_cell_deps: &[CellDep],
) -> Result<ExecutionSkeleton, AssembleError> {
    let output_capacity = sum_output_capacity(&outputs);
    if input_capacity < output_capacity {
        return Err(AssembleError::CapacityShortfall {
            inputs: input_capacity,
            outputs: output_capacity,
        });
    }
    let tx = ckb_types::core::TransactionBuilder::default()
        .inputs(inputs)
        .outputs(outputs)
        .outputs_data(outputs_data.into_iter().map(|d| d.pack()))
        .cell_deps(extra_cell_deps.iter().cloned())
        .build();
    Ok(ExecutionSkeleton {
        tx,
        fee_guard: None,
    })
}

fn protocol_script_to_packed(script: &cid_protocol::Script) -> Script {
    Script::new_builder()
        .code_hash(script.code_hash.pack())
        .hash_type(script.hash_type.into())
        .args(script.args.clone().pack())
        .build()
}

/// User Lock refund transaction. The Process state remains unspent.
/// Exact Intention capacity on every refund output (paid fee 0).
pub fn assemble_digest_incompatible(
    intentions: &[ScannedIntention],
    extra_cell_deps: &[CellDep],
) -> Result<ExecutionSkeleton, AssembleError> {
    if intentions.is_empty() {
        return Err(AssembleError::RefundUnbuildable(
            "no intentions to refund".into(),
        ));
    }
    let mut inputs = Vec::new();
    let mut input_capacity = 0u64;
    let mut outputs = Vec::new();
    let mut outputs_data = Vec::new();
    for intent in intentions {
        inputs.push(cell_input(&intent.out_point));
        input_capacity += intent.capacity;
        let (out, data) = refund_output(intent)?;
        outputs.push(out);
        outputs_data.push(data);
    }
    finish(
        inputs,
        input_capacity,
        outputs,
        outputs_data,
        extra_cell_deps,
    )
}

/// Build a refund for one lock identity using its configured fee mode.
pub(crate) fn assemble_refund_with_policy(
    intentions: &[ScannedIntention],
    cell_deps: &[CellDep],
    mode: RefundFeeMode,
    fee_rate: u64,
) -> Result<ExecutionSkeleton, AssembleError> {
    let mut skeleton = assemble_digest_incompatible(intentions, cell_deps)?;
    if mode == RefundFeeMode::Exact {
        return Ok(skeleton);
    }

    let sized_size = tx_size_in_block(&skeleton.tx);
    let fee = required_fee(&skeleton.tx, fee_rate);
    let outputs: Vec<_> = skeleton.tx.outputs().into_iter().collect();
    let budgets = outputs
        .iter()
        .zip(intentions)
        .map(|(out, intent)| {
            let occupied = cell_occupied_capacity(out, &intent.data)
                .filter(|&occupied| occupied <= intent.capacity)
                .ok_or_else(|| {
                    AssembleError::RefundUnbuildable("output below occupied capacity".into())
                })?;
            Ok(refund_fee_budget(intent.capacity, occupied))
        })
        .collect::<Result<Vec<_>, AssembleError>>()?;
    let cuts = allocate_refund_fee_cuts(&budgets, fee).map_err(|shortfall| {
        AssembleError::RefundFeeUnaffordable {
            fee,
            budget: fee - shortfall,
        }
    })?;
    let outputs = outputs
        .iter()
        .zip(intentions)
        .zip(cuts)
        .map(|((out, intent), cut)| with_capacity(out, intent.capacity - cut))
        .collect();
    skeleton.tx = skeleton
        .tx
        .as_advanced_builder()
        .set_outputs(outputs)
        .build();
    skeleton.fee_guard = Some(FeeGuard {
        sized_size,
        fee_rate,
        paid_fee: fee,
    });
    Ok(skeleton)
}

fn refund_output(intent: &ScannedIntention) -> Result<(CellOutput, Vec<u8>), AssembleError> {
    if !intent.has_supported_user_lock() {
        return Err(AssembleError::RefundUnbuildable(
            "unsupported CID user lock hash type".into(),
        ));
    }
    let user = protocol_script_to_packed(&intent.args.entry.user_lock);
    let mut builder = CellOutput::new_builder()
        .capacity(intent.capacity.pack())
        .lock(user);
    if let Some(ts) = &intent.type_script {
        let code: [u8; 32] = ts.code_hash().unpack();
        let ht: u8 = ts.hash_type().into();
        // The pinned cid-protocol revision predates the testnet xUDT TYPE_ID.
        // Drop this extra branch when the workspace pin includes that identity.
        let testnet_xudt = ht == cid_protocol::SCRIPT_HASH_TYPE_TYPE
            && code
                == ckb_types::h256!(
                    "0x25c29dc317811a6f6f3985a7a9ebc4838bd388d19d0feeecf0bcd60f6c0975bb"
                )
                .0;
        if !testnet_xudt && !cid_protocol::is_standard_xudt(&code, ht) {
            return Err(AssembleError::RefundUnbuildable(
                "non-standard type script; cannot exact-refund".into(),
            ));
        }
        let amount = intent.data.get(..cid_protocol::XUDT_AMOUNT_LEN);
        if !amount.is_some_and(|bytes| bytes.iter().any(|&byte| byte != 0)) {
            return Err(AssembleError::RefundUnbuildable(
                "xUDT refund requires a nonzero 16-byte amount".into(),
            ));
        }
        builder = builder.type_(Some(ts.clone()).pack());
    } else {
        if !intent.data.is_empty() {
            return Err(AssembleError::RefundUnbuildable(
                "untyped Intention must have empty data".into(),
            ));
        }
        let input = crate::ssri::intention_draft_cell(intent).output;
        if !cell_occupied_capacity(&input, &[]).is_some_and(|occupied| intent.capacity > occupied) {
            return Err(AssembleError::RefundUnbuildable(
                "CKB Intention capacity must exceed occupied capacity".into(),
            ));
        }
    }
    let output = builder.build();
    if !cell_occupied_capacity(&output, &intent.data)
        .is_some_and(|occupied| intent.capacity >= occupied)
    {
        return Err(AssembleError::RefundUnbuildable(
            "output below occupied capacity".into(),
        ));
    }
    Ok((output, intent.data.clone()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::process::ResolvedProcess;
    use crate::rpc::LiveCell;
    use crate::scan::ScannedIntention;
    use cid_protocol::{CidArgs, Payload, Script as CidScript};
    use ckb_types::core::ScriptHashType;
    use ckb_types::packed::{
        Byte32, Bytes, CellDep, OutPoint, RawTransaction, Script, Transaction,
    };

    fn pack_assembled(
        inputs: Vec<CellInput>,
        outputs: Vec<CellOutput>,
        outputs_data: Vec<Vec<u8>>,
    ) -> AssembledTx {
        let witnesses: Vec<ckb_types::packed::Bytes> =
            (0..inputs.len()).map(|_| Bytes::default()).collect();
        let bytes = Transaction::new_builder()
            .raw(
                RawTransaction::new_builder()
                    .inputs(inputs.pack())
                    .outputs(outputs.pack())
                    .outputs_data(outputs_data.iter().map(|d| d.as_slice().pack()).pack())
                    .build(),
            )
            .witnesses(witnesses.pack())
            .build()
            .as_slice()
            .to_vec();
        AssembledTx::from_bytes(&bytes).expect("assembled tx")
    }

    fn user_lock() -> CidScript {
        CidScript {
            code_hash: [0x42; 32],
            hash_type: 1,
            args: vec![0xEE],
        }
    }

    fn intention(fill: u8, process_hash: [u8; 32], cap: u64) -> ScannedIntention {
        let args = CidArgs::new(process_hash, user_lock(), Payload { data: vec![0xAA] });
        let lock_args = args.encode().unwrap();
        ScannedIntention {
            out_point: OutPoint::new_builder()
                .tx_hash(Byte32::from_slice(&[fill; 32]).unwrap())
                .index(0u32.pack())
                .build(),
            capacity: cap,
            type_script: None,
            data: vec![],
            lock_args,
            args,
            lock_code_hash: [0xC1; 32],
            lock_hash_type: ScriptHashType::Type,
            confirmation_block_number: 0,
        }
    }

    #[test]
    fn refund_preserves_xudt_trailing_data() {
        let mut intent = intention(1, [2; 32], 600_0000_0000);
        intent.type_script = Some(
            Script::new_builder()
                .code_hash(cid_protocol::XUDT_CODE_HASH.pack())
                .hash_type(ScriptHashType::Data1.into())
                .args([1u8; 32].to_vec().pack())
                .build(),
        );
        intent.data = [1u128.to_le_bytes().as_slice(), &[0xaa, 0xbb]].concat();
        let skeleton = assemble_digest_incompatible(std::slice::from_ref(&intent), &[]).unwrap();
        assert_eq!(
            skeleton.tx.outputs_data().get(0).unwrap().raw_data(),
            intent.data
        );
    }

    #[test]
    fn refund_preserves_testnet_xudt_scripts_amounts_and_extensions() {
        use ckb_types::h256;
        let tokens = [
            // DOSOPEOPLE
            (
                h256!("0xbf906d29291d84b5f274a4388e19ef1875dfcdc7179f4a6e6992732f28cdf3dc"),
                h256!("0xc4949ac9b3b322e1b35e87848e8013f69818d7a487bf0e135fc8cb94ba01d9d4"),
            ),
            // STT
            (
                h256!("0xa64698de85da2d94cad8853f32e085a53f6bb8e30d1da91ffb9f6d052f132585"),
                h256!("0xd7532c00fd0928bd9c9132e16d827de036d38148319bc2bf47447eb70d39037f"),
            ),
            // BTTT
            (
                h256!("0x7f4417b26f803ed049dc1d8cff0d244bad45852fc20ce9282317461f7adcf68d"),
                h256!("0x4836629b460364887cfe2286e8b02b4a8c7f4ad8e5643faea9de89f49449cb6c"),
            ),
            // ABC
            (
                h256!("0xc8dad273c2551fcabe9a9a2840daa7a2d858b7b591f1a666596a8e2571da0d7a"),
                h256!("0xc6c701cc09545cff87294c900f8a8d5e5ca02ab4ab6fa407c3338042df03ec0a"),
            ),
        ];
        let intents: Vec<_> = tokens
            .iter()
            .enumerate()
            .map(|(i, (args, expected))| {
                let mut intent = intention(i as u8, [2; 32], 600_0000_0000);
                let script = Script::new_builder()
                    .code_hash(
                        h256!("0x25c29dc317811a6f6f3985a7a9ebc4838bd388d19d0feeecf0bcd60f6c0975bb")
                            .pack(),
                    )
                    .hash_type(ScriptHashType::Type.into())
                    .args(args.0.to_vec().pack())
                    .build();
                assert_eq!(script.calc_script_hash(), expected.pack());
                intent.type_script = Some(script);
                let amount = 123_456_789u128 + i as u128;
                intent.data = [amount.to_le_bytes().as_slice(), &[0xab, 0xcd]].concat();
                intent
            })
            .collect();
        let dep = CellDep::new_builder()
            .out_point(
                OutPoint::new_builder()
                    .tx_hash(
                        h256!("0xbf6fb538763efec2a70a6a3dcb7242787087e1030c4e7d86585bc63a9d337f5f")
                            .pack(),
                    )
                    .build(),
            )
            .dep_type(ckb_types::core::DepType::Code.into())
            .build();
        let tx = assemble_digest_incompatible(&intents, std::slice::from_ref(&dep))
            .unwrap()
            .tx;
        assert_eq!(tx.cell_deps().get(0), Some(dep.clone()));
        assert_eq!(
            tx.cell_deps().get(0).unwrap().dep_type(),
            ckb_types::core::DepType::Code.into()
        );
        for (i, intent) in intents.iter().enumerate() {
            let output = tx.outputs().get(i).unwrap();
            assert_eq!(
                output.lock(),
                protocol_script_to_packed(&intent.args.entry.user_lock)
            );
            assert_eq!(output.type_().to_opt(), intent.type_script);
            assert_eq!(output.capacity(), intent.capacity.pack());
            assert_eq!(tx.outputs_data().get(i).unwrap().raw_data(), intent.data);
        }
    }

    fn testnet_xudt_script() -> Script {
        Script::new_builder()
            .code_hash(
                ckb_types::h256!(
                    "0x25c29dc317811a6f6f3985a7a9ebc4838bd388d19d0feeecf0bcd60f6c0975bb"
                )
                .pack(),
            )
            .hash_type(ScriptHashType::Type.into())
            .args(
                ckb_types::h256!(
                    "0xbf906d29291d84b5f274a4388e19ef1875dfcdc7179f4a6e6992732f28cdf3dc"
                )
                .0
                .to_vec()
                .pack(),
            )
            .build()
    }

    #[test]
    fn refund_rejects_testnet_xudt_zero_amount() {
        let mut intent = intention(1, [2; 32], 600_0000_0000);
        intent.type_script = Some(testnet_xudt_script());
        intent.data = 0u128.to_le_bytes().to_vec();
        assert!(matches!(
            refund_output(&intent),
            Err(AssembleError::RefundUnbuildable(message))
                if message.contains("nonzero 16-byte amount")
        ));
        intent.data = [0u128.to_le_bytes().as_slice(), &[0xab, 0xcd]].concat();
        assert!(matches!(
            assemble_digest_incompatible(&[intent], &[]),
            Err(AssembleError::RefundUnbuildable(message))
                if message.contains("nonzero 16-byte amount")
        ));
    }

    #[test]
    fn refund_rejects_testnet_xudt_short_data() {
        for data in [vec![], vec![1], vec![0xff; 15]] {
            let mut intent = intention(1, [2; 32], 600_0000_0000);
            intent.type_script = Some(testnet_xudt_script());
            intent.data = data;
            assert!(matches!(
                refund_output(&intent),
                Err(AssembleError::RefundUnbuildable(message))
                    if message.contains("nonzero 16-byte amount")
            ));
        }
    }

    #[test]
    fn refund_preserves_mixed_ckb_and_testnet_xudt_batch() {
        let ckb = intention(1, [2; 32], 600_0000_0000);
        let mut xudt = intention(2, [2; 32], 600_0000_0000);
        xudt.type_script = Some(testnet_xudt_script());
        xudt.data = [42u128.to_le_bytes().as_slice(), &[0x11, 0x22]].concat();
        let dep = CellDep::new_builder()
            .out_point(
                OutPoint::new_builder()
                    .tx_hash(
                        ckb_types::h256!(
                            "0xbf6fb538763efec2a70a6a3dcb7242787087e1030c4e7d86585bc63a9d337f5f"
                        )
                        .pack(),
                    )
                    .build(),
            )
            .dep_type(ckb_types::core::DepType::Code.into())
            .build();
        let tx =
            assemble_digest_incompatible(&[ckb.clone(), xudt.clone()], std::slice::from_ref(&dep))
                .unwrap()
                .tx;
        assert_eq!(tx.cell_deps().get(0), Some(dep));
        assert_eq!(
            tx.cell_deps().get(0).unwrap().dep_type(),
            ckb_types::core::DepType::Code.into()
        );

        let ckb_out = tx.outputs().get(0).unwrap();
        assert_eq!(
            ckb_out.lock(),
            protocol_script_to_packed(&ckb.args.entry.user_lock)
        );
        assert!(ckb_out.type_().to_opt().is_none());
        assert_eq!(ckb_out.capacity(), ckb.capacity.pack());
        assert!(tx.outputs_data().get(0).unwrap().raw_data().is_empty());

        let xudt_out = tx.outputs().get(1).unwrap();
        assert_eq!(
            xudt_out.lock(),
            protocol_script_to_packed(&xudt.args.entry.user_lock)
        );
        assert_eq!(xudt_out.type_().to_opt(), xudt.type_script);
        assert_eq!(xudt_out.capacity(), xudt.capacity.pack());
        assert_eq!(tx.outputs_data().get(1).unwrap().raw_data(), xudt.data);
    }

    #[test]
    fn refund_rejects_wrong_xudt_deployment_or_hash_type() {
        let testnet =
            ckb_types::h256!("0x25c29dc317811a6f6f3985a7a9ebc4838bd388d19d0feeecf0bcd60f6c0975bb")
                .0;
        for (code, hash_type) in [
            (testnet, ScriptHashType::Data1),
            (cid_protocol::XUDT_CODE_HASH, ScriptHashType::Type),
            ([0u8; 32], ScriptHashType::Type),
        ] {
            let mut intent = intention(1, [2; 32], 600_0000_0000);
            intent.type_script = Some(
                Script::new_builder()
                    .code_hash(code.pack())
                    .hash_type(hash_type.into())
                    .args([1u8; 32].to_vec().pack())
                    .build(),
            );
            intent.data = 1u128.to_le_bytes().to_vec();
            assert!(matches!(
                refund_output(&intent),
                Err(AssembleError::RefundUnbuildable(_))
            ));
        }
    }

    #[test]
    fn refund_rejects_untyped_data() {
        let mut intent = intention(1, [2; 32], 600_0000_0000);
        intent.data = vec![1];
        assert!(matches!(
            assemble_digest_incompatible(&[intent], &[]),
            Err(AssembleError::RefundUnbuildable(_))
        ));
    }

    #[test]
    fn refund_rejects_data2_user_lock() {
        let mut intent = intention(1, [2; 32], 600_0000_0000);
        intent.args.entry.user_lock.hash_type = ScriptHashType::Data2 as u8;
        intent.lock_args = intent.args.encode().unwrap();
        assert!(matches!(
            assemble_digest_incompatible(&[intent], &[]),
            Err(AssembleError::RefundUnbuildable(message)) if message.contains("user lock hash type")
        ));
    }

    fn process(hash: [u8; 32], cap: u64) -> ResolvedProcess {
        let ts = Script::new_builder()
            .code_hash([0x51u8; 32].pack())
            .hash_type(ScriptHashType::Type.into())
            .args(hash.to_vec().pack())
            .build();
        let lock = Script::new_builder()
            .code_hash([0u8; 32].pack())
            .hash_type(ScriptHashType::Type.into())
            .args(Vec::<u8>::new().pack())
            .build();
        let output = CellOutput::new_builder()
            .capacity(cap.pack())
            .lock(lock)
            .type_(Some(ts).pack())
            .build();
        let live = LiveCell {
            out_point: OutPoint::new_builder()
                .tx_hash(Byte32::from_slice(&[0x51; 32]).unwrap())
                .index(0u32.pack())
                .build(),
            output,
            data: vec![0x7f, b'E', b'L', b'F'],
        };
        ResolvedProcess {
            type_hash: crate::rpc::script_hash32(&live.type_script().unwrap()),
            live_cell: live,
            binary: vec![0x7f, b'E', b'L', b'F'],
            code_cell: None,
        }
    }

    fn beneficiary(cap: u64) -> CellOutput {
        CellOutput::new_builder()
            .capacity(cap.pack())
            .lock(
                Script::new_builder()
                    .code_hash([0x11u8; 32].pack())
                    .hash_type(ScriptHashType::Type.into())
                    .args([0x01u8].pack())
                    .build(),
            )
            .build()
    }

    fn valid_assembled(intentions: &[ScannedIntention], proc: &ResolvedProcess) -> AssembledTx {
        let mut inputs: Vec<CellInput> = intentions
            .iter()
            .map(|i| cell_input(&i.out_point))
            .collect();
        inputs.push(cell_input(&proc.live_cell.out_point));
        let mut outputs = vec![beneficiary(intentions[0].capacity)];
        let mut outputs_data = vec![vec![]];
        outputs.push(proc.live_cell.output.clone());
        outputs_data.push(proc.live_cell.data.clone());
        pack_assembled(inputs, outputs, outputs_data)
    }

    #[test]
    fn execution_from_assembled_is_byte_equal_passthrough() {
        let proc = process([0xAB; 32], 200_000_000_000);
        let intent = intention(1, proc.type_hash, 100_000_000_000);
        let assembled = valid_assembled(std::slice::from_ref(&intent), &proc);
        let raw = assembled.as_molecule_bytes().to_vec();
        let skel = execution_from_assembled(&assembled).expect("passthrough");
        assert_eq!(skel.fee_guard, None);
        assert_eq!(skel.tx.data().as_slice(), raw.as_slice());
    }

    #[test]
    fn validate_allows_unspent_fed_intention() {
        // Engine rule: assemble may spend a subset (or none) of fed Intentions.
        let proc = process([0xAB; 32], 200_000_000_000);
        let intent = intention(1, proc.type_hash, 100_000_000_000);
        let inputs = vec![cell_input(&proc.live_cell.out_point)];
        let outputs = vec![proc.live_cell.output.clone()];
        let assembled = pack_assembled(inputs, outputs, vec![proc.live_cell.data.clone()]);
        validate_assembled_tx(&assembled, &[intent], &proc, usize::MAX).expect("partial ok");
    }

    #[test]
    fn validate_allows_process_not_spent() {
        // Process state need not be an input when Intentions alone are spent.
        let proc = process([0xAB; 32], 200_000_000_000);
        let intent = intention(1, proc.type_hash, 100_000_000_000);
        let inputs = vec![cell_input(&intent.out_point)];
        let outputs = vec![beneficiary(intent.capacity)];
        let assembled = pack_assembled(inputs, outputs, vec![vec![]]);
        validate_assembled_tx(&assembled, &[intent], &proc, usize::MAX).expect("no process ok");
    }

    #[test]
    /// Backend validator permits Process-added extras; the example guest itself
    /// rejects funding inputs (38) — this does not claim the example accepts them.
    fn validate_allows_process_added_extra_inputs() {
        let proc = process([0xAB; 32], 200_000_000_000);
        let intent = intention(1, proc.type_hash, 100_000_000_000);
        let extra_op = OutPoint::new_builder()
            .tx_hash(Byte32::from_slice(&[0xFEu8; 32]).unwrap())
            .index(0u32.pack())
            .build();
        let inputs = vec![
            cell_input(&intent.out_point),
            cell_input(&proc.live_cell.out_point),
            cell_input(&extra_op),
        ];
        let outputs = vec![
            beneficiary(intent.capacity),
            proc.live_cell.output.clone(),
            beneficiary(50_000_000_000),
        ];
        let assembled = pack_assembled(
            inputs,
            outputs,
            vec![vec![], proc.live_cell.data.clone(), vec![]],
        );
        validate_assembled_tx(&assembled, &[intent], &proc, usize::MAX).expect("extras ok");
    }

    #[test]
    fn validate_rejects_type_id_continuity_break() {
        let proc = process([0xAB; 32], 200_000_000_000);
        let intent = intention(1, proc.type_hash, 100_000_000_000);
        let wrong_type = Script::new_builder()
            .code_hash([0x99u8; 32].pack())
            .hash_type(ScriptHashType::Type.into())
            .args([0x01].pack())
            .build();
        let bad_recreate = CellOutput::new_builder()
            .capacity(proc.live_cell.capacity().pack())
            .lock(proc.live_cell.lock())
            .type_(Some(wrong_type).pack())
            .build();
        let inputs = vec![
            cell_input(&intent.out_point),
            cell_input(&proc.live_cell.out_point),
        ];
        let outputs = vec![beneficiary(intent.capacity), bad_recreate];
        let assembled = pack_assembled(inputs, outputs, vec![vec![], vec![]]);
        let err = validate_assembled_tx(&assembled, &[intent], &proc, usize::MAX).unwrap_err();
        assert!(matches!(err, AssembleError::InvalidAssembled(_)));
    }

    #[test]
    fn digest_incompatible_exact_refund_no_process() {
        let intent = intention(1, [0xAB; 32], 100_000_000_000);
        let skel = assemble_digest_incompatible(std::slice::from_ref(&intent), &[]).unwrap();
        let tx = skel.tx;
        assert_eq!(tx.inputs().len(), 1);
        assert_eq!(
            tx.inputs().get(0).unwrap().previous_output(),
            intent.out_point
        );
        assert_eq!(tx.outputs().len(), 1);
        let out = tx.outputs().get(0).unwrap();
        let cap: u64 = out.capacity().unpack();
        assert_eq!(cap, intent.capacity);
        let code: [u8; 32] = out.lock().code_hash().unpack();
        assert_eq!(code, user_lock().code_hash);
        assert!(out.type_().to_opt().is_none());
        assert!(tx.header_deps().is_empty());
    }

    #[test]
    fn adjust_fee_after_merged_cell_deps_tops_up_recreate() {
        let proc = process([0xAB; 32], 200_000_000_000);
        let intent = intention(1, proc.type_hash, 100_000_000_000);
        // Reserve the pre-merge fee, as the example guest does.
        let inputs = vec![
            cell_input(&intent.out_point),
            cell_input(&proc.live_cell.out_point),
        ];
        let build = |fee: u64| {
            let recreate = with_capacity(&proc.live_cell.output, proc.live_cell.capacity() - fee);
            let outputs = vec![beneficiary(intent.capacity), recreate];
            pack_assembled(
                inputs.clone(),
                outputs,
                vec![vec![], proc.live_cell.data.clone()],
            )
        };
        let reserved = fee_from_tx_molecule_len(build(0).as_molecule_bytes().len() as u64);
        let assembled = build(reserved);
        let dep = CellDep::new_builder()
            .out_point(
                OutPoint::new_builder()
                    .tx_hash(Byte32::from_slice(&[0xDEu8; 32]).unwrap())
                    .index(0u32.pack())
                    .build(),
            )
            .build();
        let merged = assembled.with_merged_cell_deps(&[dep]);
        let before_len = merged.as_molecule_bytes().len() as u64;
        let required = fee_from_tx_molecule_len(before_len);
        assert!(required > reserved);

        let total = u128::from(proc.live_cell.capacity()) + u128::from(intent.capacity);
        let adjusted =
            adjust_fee_after_merged_cell_deps(&merged, &proc, total).expect("fee adjust");
        assert_eq!(
            adjusted.as_molecule_bytes().len(),
            merged.as_molecule_bytes().len(),
            "capacity is fixed-width; molecule length must stay stable"
        );
        let recreate_cap: u64 = adjusted.outputs[1].capacity().unpack();
        assert_eq!(proc.live_cell.capacity() - recreate_cap, required);
        let again = adjust_fee_after_merged_cell_deps(&adjusted, &proc, total).unwrap();
        assert_eq!(again.as_molecule_bytes(), adjusted.as_molecule_bytes());
    }

    #[test]
    fn funding_change_pays_all_or_part_of_the_fee() {
        let proc = process([0xAB; 32], 200_000_000_000);
        let funding = intention(2, proc.type_hash, 100_000_000_000);
        let build = |paid| {
            pack_assembled(
                vec![
                    cell_input(&proc.live_cell.out_point),
                    cell_input(&funding.out_point),
                ],
                vec![
                    proc.live_cell.output.clone(),
                    beneficiary(funding.capacity - paid),
                ],
                vec![proc.live_cell.data.clone(), vec![]],
            )
        };
        let required = fee_from_tx_molecule_len(build(0).as_molecule_bytes().len() as u64);
        let total = u128::from(proc.live_cell.capacity()) + u128::from(funding.capacity);
        for paid in [required - 1, required, required + 1] {
            let tx = build(paid);
            let adjusted = adjust_fee_after_merged_cell_deps(&tx, &proc, total).unwrap();
            let cap: u64 = adjusted.outputs[0].capacity().unpack();
            assert_eq!(
                cap,
                proc.live_cell.capacity() - required.saturating_sub(paid)
            );
            assert_eq!(adjusted.outputs[1], tx.outputs[1]);
        }
    }

    #[test]
    fn fee_adjustment_skips_transactions_without_process_state() {
        let proc = process([0xAB; 32], 200_000_000_000);
        let intent = intention(1, proc.type_hash, 100_000_000_000);
        let tx = pack_assembled(
            vec![cell_input(&intent.out_point)],
            vec![beneficiary(intent.capacity)],
            vec![vec![]],
        );
        let adjusted =
            adjust_fee_after_merged_cell_deps(&tx, &proc, intent.capacity.into()).unwrap();
        assert_eq!(tx.as_molecule_bytes(), adjusted.as_molecule_bytes());
    }

    // ---- confirmation header deps ----

    struct BlockHashRpc {
        known: std::collections::HashMap<u64, [u8; 32]>,
        fail: bool,
        calls: std::sync::atomic::AtomicUsize,
    }

    impl BlockHashRpc {
        fn new(known: std::collections::HashMap<u64, [u8; 32]>, fail: bool) -> Self {
            Self {
                known,
                fail,
                calls: std::sync::atomic::AtomicUsize::new(0),
            }
        }
    }

    impl crate::host_query::HostQueryRpc for BlockHashRpc {
        fn get_live_cell(
            &self,
            _: &ckb_types::packed::OutPoint,
        ) -> Result<Option<crate::rpc::LiveCell>, crate::rpc::RpcError> {
            Ok(None)
        }

        fn get_block_hash(&self, number: u64) -> Result<Option<[u8; 32]>, crate::rpc::RpcError> {
            self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if self.fail {
                return Err(crate::rpc::RpcError::Unavailable("injected".into()));
            }
            Ok(self.known.get(&number).copied())
        }

        fn get_header_by_number(&self, _: u64) -> Result<Option<Vec<u8>>, crate::rpc::RpcError> {
            Ok(None)
        }

        fn get_header(&self, _: &[u8; 32]) -> Result<Option<Vec<u8>>, crate::rpc::RpcError> {
            Ok(None)
        }

        fn get_cells_page(
            &self,
            _: &[u8],
            _: u64,
            _: u32,
            _: &[u8],
        ) -> Result<(Vec<crate::host_query::IndexedLiveCell>, Vec<u8>), crate::rpc::RpcError>
        {
            Ok((Vec::new(), Vec::new()))
        }
    }

    fn header_deps_of(assembled: &AssembledTx) -> Vec<[u8; 32]> {
        let tx = Transaction::from_slice(assembled.as_molecule_bytes()).expect("tx");
        tx.raw()
            .header_deps()
            .into_iter()
            .map(|d| d.unpack())
            .collect()
    }

    #[test]
    fn confirmation_header_deps_cover_spent_intentions_only() {
        let proc = process([0xAB; 32], 200_000_000_000);
        let mut a = intention(1, proc.type_hash, 100_000_000_000);
        a.confirmation_block_number = 1_000;
        let mut b = intention(2, proc.type_hash, 100_000_000_000);
        b.confirmation_block_number = 1_001;
        let mut unspent = intention(3, proc.type_hash, 100_000_000_000);
        unspent.confirmation_block_number = 1_002;

        let assembled = valid_assembled(&[a.clone(), b.clone()], &proc);
        let rpc = BlockHashRpc::new(
            std::collections::HashMap::from([
                (1_000, [0xA0; 32]),
                (1_001, [0xA1; 32]),
                (1_002, [0xA2; 32]),
            ]),
            false,
        );
        let out =
            with_confirmation_header_deps(&assembled, &[a, b, unspent], &rpc).expect("header deps");
        assert_eq!(header_deps_of(&out), vec![[0xA0; 32], [0xA1; 32]]);
    }

    #[test]
    fn confirmation_header_deps_are_deduplicated() {
        let proc = process([0xAB; 32], 200_000_000_000);
        let mut a = intention(1, proc.type_hash, 100_000_000_000);
        a.confirmation_block_number = 1_000;
        let mut b = intention(2, proc.type_hash, 100_000_000_000);
        b.confirmation_block_number = 1_000;

        let assembled = valid_assembled(&[a.clone(), b.clone()], &proc);
        let rpc = BlockHashRpc::new(
            std::collections::HashMap::from([(1_000, [0xA0; 32])]),
            false,
        );
        let out = with_confirmation_header_deps(&assembled, &[a, b], &rpc).expect("header deps");
        assert_eq!(header_deps_of(&out), vec![[0xA0; 32]]);
        assert_eq!(
            rpc.calls.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "same confirmation height must reuse one get_block_hash"
        );
    }

    #[test]
    fn missing_block_hash_fails_closed() {
        let proc = process([0xAB; 32], 200_000_000_000);
        let mut a = intention(1, proc.type_hash, 100_000_000_000);
        a.confirmation_block_number = 1_000;
        let assembled = valid_assembled(std::slice::from_ref(&a), &proc);
        let rpc = BlockHashRpc::new(std::collections::HashMap::new(), false);
        match with_confirmation_header_deps(&assembled, &[a], &rpc).unwrap_err() {
            HeaderDepError::Missing { number } => assert_eq!(number, 1_000),
            other => panic!("unexpected: {other:?}"),
        }
    }

    #[test]
    fn header_dep_lookup_failure_is_transient() {
        let proc = process([0xAB; 32], 200_000_000_000);
        let mut a = intention(1, proc.type_hash, 100_000_000_000);
        a.confirmation_block_number = 1_000;
        let assembled = valid_assembled(std::slice::from_ref(&a), &proc);
        let rpc = BlockHashRpc::new(std::collections::HashMap::new(), true);
        match with_confirmation_header_deps(&assembled, &[a], &rpc).unwrap_err() {
            HeaderDepError::Lookup(_) => {}
            other => panic!("unexpected: {other:?}"),
        }
    }

    #[test]
    fn header_deps_untouched_when_no_intention_is_spent() {
        let proc = process([0xAB; 32], 200_000_000_000);
        let fed = intention(1, proc.type_hash, 100_000_000_000);
        let assembled = pack_assembled(
            vec![cell_input(&proc.live_cell.out_point)],
            vec![proc.live_cell.output.clone()],
            vec![proc.live_cell.data.clone()],
        );
        let rpc = BlockHashRpc::new(std::collections::HashMap::new(), false);
        let out = with_confirmation_header_deps(&assembled, &[fed], &rpc).expect("unchanged");
        assert_eq!(out.as_molecule_bytes(), assembled.as_molecule_bytes());
    }
}
