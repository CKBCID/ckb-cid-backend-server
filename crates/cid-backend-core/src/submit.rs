use crate::assemble::ExecutionSkeleton;
use crate::rpc::{out_point_key, Rpc, RpcError};
use ckb_types::core::TransactionView;
use ckb_types::packed::{Byte32, OutPoint};
use ckb_types::prelude::*;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

// An unanswered send can still finish after the next status lookup.
const ADMISSION_GRACE: Duration = Duration::from_secs(30);

/// Upper bound for remembered dry-run / submit rejection fingerprints.
/// Evicting an old entry only retries that candidate; it cannot submit a
/// previously accepted spend.
pub const MAX_REJECTED_COMBOS: usize = 4096;

/// Bounded FIFO set. Repeated rejections keep their original insertion order.
#[derive(Clone, Debug, Default)]
pub struct RejectedCombos {
    members: HashSet<Arc<[u8]>>,
    order: VecDeque<Arc<[u8]>>,
}

impl RejectedCombos {
    pub fn contains(&self, fingerprint: &[u8]) -> bool {
        self.members.contains(fingerprint)
    }

    pub fn len(&self) -> usize {
        self.members.len()
    }

    pub fn is_empty(&self) -> bool {
        self.members.is_empty()
    }

    pub fn insert(&mut self, fingerprint: Vec<u8>) {
        if self.contains(&fingerprint) {
            return;
        }
        if self.len() == MAX_REJECTED_COMBOS {
            let oldest = self.order.pop_front().expect("full rejection cache");
            self.members.remove(&oldest);
        }
        let fingerprint: Arc<[u8]> = fingerprint.into();
        self.members.insert(fingerprint.clone());
        self.order.push_back(fingerprint);
    }

    pub fn clear(&mut self) {
        self.members.clear();
        self.order.clear();
    }
}

/// In-memory submit bookkeeping. Restart drops this; the next scan is the
/// source of truth.
#[derive(Clone, Debug, Default)]
pub struct SubmitState {
    pub in_flight: HashSet<Vec<u8>>,
    /// Conflict (retry next tick if the cell is still live). Informational.
    pub failed: HashSet<Vec<u8>>,
    /// Legacy outpoint skip set. SubmitRejected no longer writes here: a
    /// transaction-level reject cannot prove an individual Intention is invalid.
    pub rejected: HashSet<Vec<u8>>,
    /// Rejected packed transactions (including witnesses), scoped to execution code.
    pub rejected_combos: RejectedCombos,
    /// Acknowledged or ambiguous tx hash bytes → consumed outpoints treated as in-flight
    /// until the tx is dropped or reaches confirmation depth.
    pub pending: HashMap<Vec<u8>, PendingTx>,
}

#[derive(Clone, Debug)]
pub struct PendingTx {
    /// Start of this send attempt, including one with a lost admission response.
    pub(crate) submitted_at: Instant,
    pub consumed: Vec<Vec<u8>>,
    /// Outputs of this tx (e.g. Process recreate). Occupied until settlement
    /// so a confirming digest_ok cannot be spent again on the same fork.
    pub created: Vec<Vec<u8>>,
    /// True after we have observed `TxStatus::Committed` at least once.
    pub seen_committed: bool,
    /// True only when the latest status poll reports Committed.
    pub currently_committed: bool,
    /// Keep an ambiguous send occupied through initially unknown lookups.
    pub(crate) admission_deadline: Option<Instant>,
}

impl SubmitState {
    pub fn pending_occupies(&self, op: &OutPoint) -> bool {
        let k = out_point_key(op);
        self.pending
            .values()
            .any(|p| p.consumed.iter().any(|o| o == &k) || p.created.iter().any(|o| o == &k))
    }
    pub fn pending_occupied_keys(&self) -> HashSet<Vec<u8>> {
        self.pending
            .values()
            .flat_map(|p| p.consumed.iter().chain(p.created.iter()).cloned())
            .collect()
    }

    pub fn remember_rejection(&mut self, fingerprint: Vec<u8>) {
        self.rejected_combos.insert(fingerprint);
    }
}

/// Result of a pre-submit dry-run gate.
pub enum DryRunGate {
    Proceed,
    Rejected(String),
    Skip(RpcError),
}

pub fn dry_run_gate<R: Rpc>(rpc: &R, tx: &TransactionView) -> DryRunGate {
    match rpc.dry_run_transaction(tx) {
        Ok(()) => DryRunGate::Proceed,
        Err(RpcError::SubmitRejected(m)) => DryRunGate::Rejected(m),
        Err(e) => DryRunGate::Skip(e),
    }
}

pub fn submit_execution<R: Rpc>(
    rpc: &R,
    skeleton: &ExecutionSkeleton,
    state: &mut SubmitState,
    consumed: &[OutPoint],
) -> Result<Byte32, RpcError> {
    // Fail closed if the sized empty-witness skeleton drifted before RPC.
    if let Some(guard) = &skeleton.fee_guard {
        if let Err(e) = guard.verify(&skeleton.tx) {
            return Err(RpcError::SubmitRejected(format!("fee_guard: {e}")));
        }
    }
    let submitted_at = Instant::now();
    let result = rpc.submit_transaction(&skeleton.tx);
    let hash = match &result {
        Ok(hash) => hash.clone(),
        // A transport error can occur after the node has admitted the tx.
        Err(RpcError::Unavailable(_)) => skeleton.tx.hash(),
        Err(_) => {
            if matches!(result, Err(RpcError::Conflict(_))) {
                state.failed.extend(consumed.iter().map(out_point_key));
            }
            // A transaction-level reject does not blacklist consumed outpoints.
            for op in consumed {
                state.in_flight.remove(&out_point_key(op));
            }
            return result;
        }
    };
    let mut keys = Vec::with_capacity(consumed.len());
    for op in consumed {
        let k = out_point_key(op);
        state.in_flight.insert(k.clone());
        state.failed.remove(&k);
        state.rejected.remove(&k);
        keys.push(k);
    }
    let created = (0..skeleton.tx.outputs().len())
        .map(|i| {
            let op = OutPoint::new_builder()
                .tx_hash(hash.clone())
                .index((i as u32).pack())
                .build();
            out_point_key(&op)
        })
        .collect();
    state.pending.insert(
        hash.as_slice().to_vec(),
        PendingTx {
            submitted_at,
            consumed: keys,
            created,
            seen_committed: false,
            currently_committed: false,
            admission_deadline: result.is_err().then(|| Instant::now() + ADMISSION_GRACE),
        },
    );
    result
}

/// The raw CKB transaction hash excludes witnesses, which can fix a rejection.
pub(crate) fn transaction_fingerprint(molecule: &[u8], execution_code_key: &[u8]) -> Vec<u8> {
    let hash = ckb_types::packed::CellOutput::calc_data_hash(molecule);
    [hash.as_slice(), execution_code_key].concat()
}

/// Legacy input-only key, unsuitable for transaction-level rejection caching.
pub fn combo_fingerprint(
    intentions: &[OutPoint],
    process: Option<&OutPoint>,
    execution_code_key: &[u8],
) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.extend_from_slice(&(intentions.len() as u32).to_le_bytes());
    for op in intentions {
        buf.extend(out_point_key(op));
    }
    match process {
        Some(p) => {
            buf.push(1);
            buf.extend(out_point_key(p));
        }
        None => buf.push(0),
    }
    buf.extend_from_slice(&(execution_code_key.len() as u32).to_le_bytes());
    buf.extend_from_slice(execution_code_key);
    buf
}

/// Stable key for Type-ID–resolved code CellDep outpoints (config order).
pub fn execution_code_key(type_id_outpoints: &[OutPoint]) -> Vec<u8> {
    let mut buf = Vec::with_capacity(4 + type_id_outpoints.len() * 36);
    buf.extend_from_slice(&(type_id_outpoints.len() as u32).to_le_bytes());
    for op in type_id_outpoints {
        buf.extend(out_point_key(op));
    }
    buf
}

#[cfg(test)]
mod tests {
    use super::*;
    use ckb_types::packed::Transaction;

    #[test]
    fn rejection_key_includes_witnesses_and_execution_code() {
        let make_tx = |byte: u8| {
            let witness: ckb_types::packed::Bytes = vec![byte].pack();
            Transaction::new_builder()
                .witnesses(vec![witness].pack())
                .build()
        };
        let first = make_tx(1);
        let second = make_tx(2);
        assert_eq!(first.raw().as_slice(), second.raw().as_slice());
        let key = transaction_fingerprint(first.as_slice(), &[1]);
        assert_ne!(key, transaction_fingerprint(second.as_slice(), &[1]));
        assert_ne!(key, transaction_fingerprint(first.as_slice(), &[2]));
    }

    #[test]
    fn rejected_combos_evict_oldest_without_refreshing_duplicates() {
        let mut state = SubmitState::default();
        for i in 0..MAX_REJECTED_COMBOS {
            state.remember_rejection(i.to_le_bytes().to_vec());
        }
        for _ in 0..10 {
            state.remember_rejection(0usize.to_le_bytes().to_vec());
        }
        assert_eq!(state.rejected_combos.order.len(), MAX_REJECTED_COMBOS);
        for i in MAX_REJECTED_COMBOS..MAX_REJECTED_COMBOS + 2 {
            state.remember_rejection(i.to_le_bytes().to_vec());
        }
        let cache = &mut state.rejected_combos;
        assert_eq!(cache.len(), MAX_REJECTED_COMBOS);
        for i in 0..MAX_REJECTED_COMBOS + 2 {
            assert_eq!(cache.contains(&i.to_le_bytes()), i >= 2, "fingerprint {i}");
        }
        cache.clear();
        assert!(cache.is_empty());
        assert!(cache.order.is_empty());
    }

    #[test]
    fn rejected_combos_are_bounded() {
        let mut state = SubmitState::default();
        for i in 0..(MAX_REJECTED_COMBOS + 8) {
            state.remember_rejection(i.to_le_bytes().to_vec());
        }
        assert_eq!(state.rejected_combos.len(), MAX_REJECTED_COMBOS);
        state.remember_rejection(0usize.to_le_bytes().to_vec());
        assert_eq!(state.rejected_combos.len(), MAX_REJECTED_COMBOS);
    }
}
