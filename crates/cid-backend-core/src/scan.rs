use crate::host_query::{HostQueryRpc, DEFAULT_HOST_QUERY_PAGE_LIMIT};
use crate::rpc::{out_point_key, LiveCell, Rpc, RpcError};
use cid_intention_filter::{
    intention_belongs_to_process, intention_process_type_id, IntentionRouteError, Order,
};
use cid_process_executor::host_query::{Script as HqScript, ScriptType};
use cid_process_executor::SearchKey;
use cid_protocol::{CidArgs, Script as CidScript};
use ckb_types::core::ScriptHashType;
use ckb_types::packed::{OutPoint, Script};
use ckb_types::prelude::*;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::time::{Duration, Instant};

/// Safety caps for one Process tick scan. If a cap stops the scan before
/// completion, the worker saves the continuation cursor and skips
/// `Process.assemble` unless `assemble == 1`. The cursor advances past an
/// oversized first matching page after processing it, but rewinds to the
/// start of a later page that would exceed the memory cap.
#[derive(Clone, Copy, Debug)]
pub struct TickScanLimits {
    pub page_limit: u32,
    pub max_pages: usize,
    pub time_budget: Duration,
    pub max_memory_bytes: usize,
}

impl Default for TickScanLimits {
    fn default() -> Self {
        Self {
            page_limit: 50,
            max_pages: 2_000,
            time_budget: Duration::from_secs(60),
            max_memory_bytes: 64 * 1024 * 1024,
        }
    }
}

#[derive(Clone, Debug)]
pub struct ScannedIntention {
    pub out_point: OutPoint,
    pub capacity: u64,
    pub type_script: Option<Script>,
    pub data: Vec<u8>,
    pub lock_args: Vec<u8>,
    pub args: CidArgs,
    /// CID lock `code_hash` from the live cell (deployment identity).
    pub lock_code_hash: [u8; 32],
    /// CID lock `hash_type` from the live cell.
    pub lock_hash_type: ScriptHashType,
    /// Confirmation block height from the indexer (`get_cells` metadata).
    /// Fed into `Process.handle` so first-order time (payload order_time == 0)
    /// can be compared without a chain lookup inside the Process.
    pub confirmation_block_number: u64,
}

impl ScannedIntention {
    /// The CID dispatcher decodes the user lock before selecting a spend branch.
    pub(crate) fn has_supported_user_lock(&self) -> bool {
        matches!(self.args.entry.user_lock.hash_type, 0..=2)
    }

    pub(crate) fn protocol_lock(&self) -> CidScript {
        CidScript {
            code_hash: self.lock_code_hash,
            hash_type: self.lock_hash_type as u8,
            args: self.lock_args.clone(),
        }
    }

    pub fn belongs_to_process(
        &self,
        cid_code_hash: &[u8; 32],
        process_type_hash: &[u8; 32],
    ) -> Result<(), IntentionRouteError> {
        intention_belongs_to_process(&self.protocol_lock(), cid_code_hash, process_type_hash)
    }

    /// Kept for settlement-time same-lock checks; discovery no longer dedupes.
    #[allow(dead_code)]
    pub(crate) fn lock_group_key(&self) -> ([u8; 32], ScriptHashType, &[u8]) {
        (self.lock_code_hash, self.lock_hash_type, &self.lock_args)
    }

    pub fn lock_identity(&self) -> crate::fee::CidLockIdentity {
        crate::fee::CidLockIdentity::new(self.lock_code_hash, self.lock_hash_type)
    }
}

pub fn decode_cells(cells: Vec<LiveCell>) -> Vec<ScannedIntention> {
    let mut out = Vec::new();
    for cell in cells {
        match decode_one(&cell) {
            Some(item) => out.push(item),
            None => {
                log::warn!(
                    "skipping intention with undecodable CID lock args, out_point={:?}",
                    cell.out_point
                );
            }
        }
    }
    out
}

fn decode_one(cell: &LiveCell) -> Option<ScannedIntention> {
    decode_one_with_height(cell, 0)
}

fn decode_one_with_height(
    cell: &LiveCell,
    confirmation_block_number: u64,
) -> Option<ScannedIntention> {
    let lock = cell.lock();
    let lock_args: Vec<u8> = lock.args().unpack();
    let args = CidArgs::decode(&lock_args).ok()?;
    let lock_code_hash: [u8; 32] = lock.code_hash().unpack();
    let lock_hash_type = ScriptHashType::try_from(lock.hash_type()).ok()?;
    Some(ScannedIntention {
        out_point: cell.out_point.clone(),
        capacity: cell.capacity(),
        type_script: cell.type_script(),
        data: cell.data.clone(),
        lock_args,
        args,
        lock_code_hash,
        lock_hash_type,
        confirmation_block_number,
    })
}

pub fn scan_intentions<R: Rpc>(
    rpc: &R,
    cid_code_hash: &[u8; 32],
    hash_type: ScriptHashType,
) -> Result<Vec<ScannedIntention>, RpcError> {
    let cells = rpc.list_live_intentions(cid_code_hash, hash_type)?;
    Ok(decode_cells(cells))
}

/// Scan multiple CID lock identities (primary + extras), preserving ASC order
/// of first appearance and de-duplicating by out_point.
pub fn scan_intentions_multi<R: Rpc>(
    rpc: &R,
    identities: &[([u8; 32], ScriptHashType)],
) -> Result<Vec<ScannedIntention>, RpcError> {
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for (code_hash, hash_type) in identities {
        for item in scan_intentions(rpc, code_hash, *hash_type)? {
            let k = out_point_key(&item.out_point);
            if seen.insert(k) {
                out.push(item);
            }
        }
    }
    Ok(out)
}

fn cid_search_key(
    cid_code_hash: &[u8; 32],
    hash_type: ScriptHashType,
    with_data: bool,
) -> Result<Vec<u8>, RpcError> {
    let key = SearchKey {
        script: HqScript {
            code_hash: *cid_code_hash,
            hash_type: hash_type as u8,
            args: vec![],
        },
        script_type: ScriptType::Lock,
        script_search_mode: None,
        filter: None,
        with_data: Some(with_data),
        group_by_transaction: None,
    };
    serde_molecule::to_vec(&key, false)
        .map_err(|e| RpcError::Unavailable(format!("search key encode: {e}")))
}

// At 50 cells per page, inspect at most 100,000 raw cells, plus one empty
// terminal page. Bound memory for opaque indexer cursors independently.
const MAX_BACKLOG_PAGES: usize = 2_000;
const MAX_BACKLOG_CURSOR_BYTES: usize = 8 * 1024 * 1024;
// A blocking request already in progress may finish later. Discard its result.
const BACKLOG_TIME_BUDGET: Duration = Duration::from_secs(60);

/// One independent ascending pass over live CID cells, without cell data.
/// Includes registered Processes with zero matches. The caller must subtract
/// in-flight outpoints. Never advance a worker cursor or return a partial sample.
pub fn scan_backlog<R: HostQueryRpc>(
    rpc: &R,
    cid_code_hash: &[u8; 32],
    hash_type: ScriptHashType,
    registered: &BTreeSet<[u8; 32]>,
) -> Result<BTreeMap<[u8; 32], HashSet<Vec<u8>>>, RpcError> {
    if registered.is_empty() {
        return Ok(BTreeMap::new());
    }
    let started = Instant::now();
    let key = cid_search_key(cid_code_hash, hash_type, false)?;
    let mut owners = HashMap::new();
    let mut cursor = Vec::new();
    let mut seen = HashSet::new();
    let mut remaining = MAX_BACKLOG_CURSOR_BYTES;
    let limit = DEFAULT_HOST_QUERY_PAGE_LIMIT;
    loop {
        if started.elapsed() >= BACKLOG_TIME_BUDGET {
            return Err(RpcError::Unavailable("backlog scan timed out".into()));
        }
        let (page, next) = rpc.get_cells_page(&key, Order::Asc.as_u64(), limit, &cursor)?;
        if page.len() > limit as usize || (page.is_empty() && !next.is_empty()) {
            return Err(RpcError::Unavailable("invalid backlog page size".into()));
        }
        // A missing last_cursor is also decoded as empty. A full page alone
        // cannot establish that the indexer returned the entire live set.
        if page.len() == limit as usize && next.is_empty() {
            return Err(RpcError::Unavailable(
                "full backlog page without cursor".into(),
            ));
        }
        if seen.len() == MAX_BACKLOG_PAGES && !page.is_empty() {
            return Err(RpcError::Unavailable("backlog page budget exceeded".into()));
        }
        for indexed in page {
            let Some(item) = decode_one(&indexed.cell) else {
                continue;
            };
            let hash = item.args.process_type_hash;
            if item.lock_hash_type != hash_type
                || !registered.contains(&hash)
                || !item.has_supported_user_lock()
                || item.belongs_to_process(cid_code_hash, &hash).is_err()
            {
                continue;
            }
            let previous = owners.insert(out_point_key(&item.out_point), hash);
            if previous.is_some_and(|other| other != hash) {
                return Err(RpcError::Unavailable(
                    "conflicting backlog outpoint owners".into(),
                ));
            }
        }
        if next.is_empty() {
            break;
        }
        remaining = remaining
            .checked_sub(next.len())
            .ok_or_else(|| RpcError::Unavailable("backlog cursor budget exceeded".into()))?;
        if !seen.insert(next.clone()) {
            return Err(RpcError::Unavailable("repeated backlog cursor".into()));
        }
        cursor = next;
    }
    if started.elapsed() >= BACKLOG_TIME_BUDGET {
        return Err(RpcError::Unavailable("backlog scan timed out".into()));
    }
    let mut backlog: BTreeMap<_, _> = registered.iter().map(|&h| (h, HashSet::new())).collect();
    for (outpoint, hash) in owners {
        backlog.entry(hash).or_default().insert(outpoint);
    }
    Ok(backlog)
}

/// Result of a cursor-based Intention feed for one Process.
#[derive(Clone, Debug, Default)]
pub struct IntentionFeed {
    pub items: Vec<ScannedIntention>,
    /// Next indexer cursor. Empty means exhausted; callers may wrap to `[]`.
    pub next_cursor: Vec<u8>,
    /// True when the indexer reported no further pages (before wrap).
    pub exhausted: bool,
}

/// One indexer page of Intentions matching `process_type_hash`.
#[derive(Clone, Debug, Default)]
pub struct IntentionPage {
    pub items: Vec<ScannedIntention>,
    /// Cursor at the start of this page (for partial-page continuation).
    pub page_cursor: Vec<u8>,
    /// Next indexer cursor. Empty means exhausted.
    pub next_cursor: Vec<u8>,
    pub exhausted: bool,
    /// Raw cells returned on this page, including non-matching locks.
    pub raw_len: usize,
}

/// Fetch one indexer page and keep Intentions for `process_type_hash`.
pub fn scan_intention_page<R: HostQueryRpc>(
    rpc: &R,
    cid_code_hash: &[u8; 32],
    hash_type: ScriptHashType,
    process_type_hash: &[u8; 32],
    order: Order,
    after: &[u8],
    page_limit: u32,
) -> Result<IntentionPage, RpcError> {
    let limit = if page_limit == 0 { 50 } else { page_limit };
    let key_bytes = cid_search_key(cid_code_hash, hash_type, true)?;
    let (page, next) = rpc.get_cells_page(&key_bytes, order.as_u64(), limit, after)?;
    if page.len() > limit as usize {
        return Err(RpcError::Unavailable(
            "indexer exceeded requested page limit".into(),
        ));
    }
    if page.is_empty() {
        return Ok(IntentionPage {
            page_cursor: after.to_vec(),
            exhausted: true,
            ..IntentionPage::default()
        });
    }
    if !next.is_empty() && next == after {
        return Err(RpcError::Unavailable(
            "indexer cursor did not advance after a non-empty page".into(),
        ));
    }
    let mut items = Vec::new();
    for indexed in &page {
        if let Some(item) = decode_one_with_height(&indexed.cell, indexed.block_number) {
            if intention_process_type_id(&item.protocol_lock(), cid_code_hash)
                .ok()
                .as_ref()
                == Some(process_type_hash)
            {
                items.push(item);
            }
        }
    }
    let exhausted = next.is_empty();
    Ok(IntentionPage {
        items,
        page_cursor: after.to_vec(),
        next_cursor: next,
        exhausted,
        raw_len: page.len(),
    })
}

pub fn intention_scan_bytes(item: &ScannedIntention) -> usize {
    item.data
        .len()
        .saturating_add(item.lock_args.len())
        .saturating_add(item.out_point.as_slice().len())
        .saturating_add(128)
}

/// Scan up to `max` Intentions for `process_type_hash` via indexer pages.
///
/// Choice (open): when the cursor is exhausted, return `exhausted=true` and an
/// empty `next_cursor`. The sequencer wraps to the start on the next tick.
pub fn scan_intentions_for_process<R: HostQueryRpc>(
    rpc: &R,
    cid_code_hash: &[u8; 32],
    hash_type: ScriptHashType,
    process_type_hash: &[u8; 32],
    order: Order,
    after: &[u8],
    max: u32,
) -> Result<IntentionFeed, RpcError> {
    if max == 0 {
        return Ok(IntentionFeed {
            next_cursor: after.to_vec(),
            ..IntentionFeed::default()
        });
    }
    let key_bytes = cid_search_key(cid_code_hash, hash_type, true)?;
    let order_u64 = order.as_u64();
    let mut cursor = after.to_vec();
    let mut items = Vec::new();
    let mut exhausted = false;
    const PAGE: u32 = 50;
    while items.len() < max as usize {
        // A cursor covers the entire page. Bound it so even an all-matching
        // page fits, and advance independently of which inputs assemble spends.
        let limit = PAGE.min(max - items.len() as u32);
        let (page, next) = rpc.get_cells_page(&key_bytes, order_u64, limit, &cursor)?;
        if page.len() > limit as usize {
            return Err(RpcError::Unavailable(
                "indexer exceeded requested page limit".into(),
            ));
        }
        if page.is_empty() {
            exhausted = true;
            cursor.clear();
            break;
        }
        for indexed in page {
            if let Some(item) = decode_one_with_height(&indexed.cell, indexed.block_number) {
                if intention_process_type_id(&item.protocol_lock(), cid_code_hash)
                    .ok()
                    .as_ref()
                    == Some(process_type_hash)
                {
                    items.push(item);
                }
            }
        }
        // Empty next is normal end-of-scan; a repeated non-empty cursor would hang.
        if !next.is_empty() && next == cursor {
            return Err(RpcError::Unavailable(
                "indexer cursor did not advance after a non-empty page".into(),
            ));
        }
        cursor = next;
        if cursor.is_empty() {
            exhausted = true;
            break;
        }
    }
    Ok(IntentionFeed {
        items,
        next_cursor: cursor,
        exhausted,
    })
}

pub fn bucket_by_process_type_hash(
    intentions: Vec<ScannedIntention>,
    cid_code_hash: &[u8; 32],
) -> Vec<([u8; 32], Vec<ScannedIntention>)> {
    let mut first_seen: Vec<[u8; 32]> = Vec::new();
    let mut map: HashMap<[u8; 32], Vec<ScannedIntention>> = HashMap::new();
    for item in intentions {
        let hash = match intention_process_type_id(&item.protocol_lock(), cid_code_hash) {
            Ok(hash) => hash,
            Err(reason) => {
                tracing::warn!(target: "cid_backend", event = "scan.unroutable",
                    out_point = ?item.out_point, ?reason);
                continue;
            }
        };
        if !map.contains_key(&hash) {
            first_seen.push(hash);
        }
        map.entry(hash).or_default().push(item);
    }
    first_seen
        .into_iter()
        .map(|h| (h, map.remove(&h).unwrap_or_default()))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::host_query::IndexedLiveCell;
    use crate::rpc::LiveCell;
    use cid_protocol::{CidArgs, Payload, Script as CidScript};
    use ckb_types::core::ScriptHashType;
    use ckb_types::packed::{Byte32, CellOutput, OutPoint, Script};

    fn op(fill: u8) -> OutPoint {
        OutPoint::new_builder()
            .tx_hash(Byte32::from_slice(&[fill; 32]).unwrap())
            .index(0u32.pack())
            .build()
    }

    fn cell(fill: u8, args: Vec<u8>) -> LiveCell {
        let lock = Script::new_builder()
            .code_hash([0xC1u8; 32].pack())
            .hash_type(ScriptHashType::Type.into())
            .args(args.pack())
            .build();
        LiveCell {
            out_point: op(fill),
            output: CellOutput::new_builder()
                .capacity(100_0000_0000u64.pack())
                .lock(lock)
                .build(),
            data: vec![],
        }
    }

    fn user_lock() -> CidScript {
        CidScript {
            code_hash: [0x42; 32],
            hash_type: 1,
            args: vec![0x01],
        }
    }

    fn cid_args(process: [u8; 32]) -> Vec<u8> {
        CidArgs::new(process, user_lock(), Payload { data: vec![0xAA] })
            .encode()
            .unwrap()
    }

    #[test]
    fn decode_skips_bad_args_and_keeps_good() {
        let good = cell(1, cid_args([0x11; 32]));
        let bad = cell(2, vec![0x00; 8]);
        let good2 = cell(3, cid_args([0x22; 32]));
        let decoded = decode_cells(vec![good.clone(), bad, good2.clone()]);
        assert_eq!(decoded.len(), 2);
        assert_eq!(decoded[0].out_point, good.out_point);
        assert_eq!(decoded[0].args.process_type_hash, [0x11; 32]);
        assert_eq!(decoded[1].out_point, good2.out_point);
        assert_eq!(decoded[1].lock_args, cid_args([0x22; 32]));
    }

    #[test]
    fn bucket_preserves_asc_and_first_seen_hash_order() {
        let p_a = [0xAA; 32];
        let p_b = [0xBB; 32];
        let cells = vec![
            cell(1, cid_args(p_a)),
            cell(2, cid_args(p_b)),
            cell(3, cid_args(p_a)),
        ];
        let decoded = decode_cells(cells);
        let buckets = bucket_by_process_type_hash(decoded, &[0xC1; 32]);
        assert_eq!(buckets.len(), 2);
        assert_eq!(buckets[0].0, p_a);
        assert_eq!(buckets[1].0, p_b);
        assert_eq!(buckets[0].1.len(), 2);
        assert_eq!(
            buckets[0].1[0].out_point.tx_hash(),
            Byte32::from_slice(&[1u8; 32]).unwrap()
        );
        assert_eq!(
            buckets[0].1[1].out_point.tx_hash(),
            Byte32::from_slice(&[3u8; 32]).unwrap()
        );
        assert_eq!(buckets[1].1.len(), 1);
    }

    #[derive(Default)]
    struct PageRpc {
        /// after-cursor → (page cells, next cursor)
        pages: std::collections::HashMap<Vec<u8>, (Vec<LiveCell>, Vec<u8>)>,
        data_free_calls: std::cell::Cell<usize>,
    }

    impl HostQueryRpc for PageRpc {
        fn get_live_cell(&self, _: &OutPoint) -> Result<Option<LiveCell>, crate::rpc::RpcError> {
            Ok(None)
        }
        fn get_block_hash(&self, _: u64) -> Result<Option<[u8; 32]>, crate::rpc::RpcError> {
            Ok(None)
        }
        fn get_header_by_number(&self, _: u64) -> Result<Option<Vec<u8>>, crate::rpc::RpcError> {
            Ok(None)
        }
        fn get_header(&self, _: &[u8; 32]) -> Result<Option<Vec<u8>>, crate::rpc::RpcError> {
            Ok(None)
        }
        fn get_cells_page(
            &self,
            key: &[u8],
            order: u64,
            limit: u32,
            after: &[u8],
        ) -> Result<(Vec<IndexedLiveCell>, Vec<u8>), crate::rpc::RpcError> {
            let key = crate::host_query::search_key_molecule_to_json(key)?;
            if key["with_data"] == false {
                assert_eq!(key["script_type"], "lock");
                assert_eq!(key["script_search_mode"], "prefix");
                assert_eq!(key["script"]["args"], "0x");
                assert_eq!(key["script"]["hash_type"], "type");
                assert_eq!(order, Order::Asc.as_u64());
                assert_eq!(limit, DEFAULT_HOST_QUERY_PAGE_LIMIT);
                self.data_free_calls.set(self.data_free_calls.get() + 1);
            }
            let (cells, next) = self
                .pages
                .get(after)
                .cloned()
                .ok_or_else(|| RpcError::Unavailable("missing mock page".into()))?;
            let page = cells
                .into_iter()
                .map(|cell| IndexedLiveCell {
                    cell,
                    block_number: 1,
                    tx_index: 0,
                })
                .collect();
            Ok((page, next))
        }
    }

    #[test]
    fn backlog_routes_all_registered_processes_once_and_deduplicates_only_outpoints() {
        let a = [0x11; 32];
        let b = [0x22; 32];
        let idle = [0x33; 32];
        let first = cell(1, cid_args(a));
        let mut second = first.clone();
        second.out_point = op(1).as_builder().index(1u32.pack()).build();
        let mut unsupported = user_lock();
        unsupported.hash_type = 4;
        let bad_lock = CidArgs::new(a, unsupported, Payload::default())
            .encode()
            .unwrap();
        let mut foreign = cell(6, cid_args(a));
        let other_lock = foreign
            .lock()
            .as_builder()
            .code_hash([0xff; 32].pack())
            .build();
        foreign.output = foreign.output.as_builder().lock(other_lock).build();
        let cursor = b"opaque-indexer-cursor".to_vec();
        let page_one = vec![
            first.clone(),
            cell(3, cid_args(b)),
            cell(4, cid_args([0x44; 32])),
        ];
        let page_two = vec![
            first.clone(),
            second.clone(),
            cell(5, bad_lock),
            foreign,
            cell(7, vec![]),
        ];
        let rpc = PageRpc {
            pages: HashMap::from([
                (vec![], (page_one, cursor.clone())),
                (cursor, (page_two, vec![1])),
                (vec![1], (vec![], vec![])),
            ]),
            ..Default::default()
        };
        let scan = |registered: &BTreeSet<[u8; 32]>| {
            scan_backlog(&rpc, &[0xC1; 32], ScriptHashType::Type, registered).unwrap()
        };
        assert!(scan(&BTreeSet::new()).is_empty());
        assert_eq!(rpc.data_free_calls.get(), 0);
        let registered = BTreeSet::from([a, b, idle]);
        let result = scan(&registered);
        assert_eq!(rpc.data_free_calls.get(), 3);
        assert_eq!(result.len(), 3);
        assert_eq!(
            result[&a],
            HashSet::from([
                out_point_key(&first.out_point),
                out_point_key(&second.out_point)
            ])
        );
        assert_eq!(result[&b], HashSet::from([out_point_key(&op(3))]));
        assert!(result[&idle].is_empty());
        assert_eq!(scan(&registered), result);
        assert_eq!(rpc.data_free_calls.get(), 6);
    }

    #[test]
    fn backlog_rejects_incomplete_or_inconsistent_scans() {
        let a = [0x11; 32];
        let b = [0x22; 32];
        let first = cell(1, cid_args(a));
        let limit = DEFAULT_HOST_QUERY_PAGE_LIMIT as usize;
        let registered = BTreeSet::from([a, b]);
        for (page, next, reason) in [
            (vec![first.clone(); limit + 1], vec![3], "page size"),
            (vec![first.clone(); limit], vec![], "without cursor"),
            (vec![], vec![3], "page size"),
            (vec![first.clone()], vec![1], "repeated"),
            (vec![first.clone()], vec![3], "missing mock page"),
            (
                vec![first.clone()],
                vec![0; MAX_BACKLOG_CURSOR_BYTES],
                "cursor budget",
            ),
            (vec![cell(1, cid_args(b))], vec![], "conflicting"),
        ] {
            let rpc = PageRpc {
                pages: HashMap::from([
                    (vec![], (vec![first.clone()], vec![1])),
                    (vec![1], (vec![first.clone()], vec![2])),
                    (vec![2], (page, next)),
                ]),
                ..Default::default()
            };
            let error =
                scan_backlog(&rpc, &[0xC1; 32], ScriptHashType::Type, &registered).unwrap_err();
            assert!(
                matches!(error, RpcError::Unavailable(ref msg) if msg.contains(reason)),
                "{error:?}"
            );
        }
    }

    #[test]
    fn backlog_bounds_even_a_stream_of_distinct_cursors_with_no_registered_matches() {
        let hash = [0x11; 32];
        let mut rpc = PageRpc::default();
        let mut cursor = vec![];
        for i in 1..=MAX_BACKLOG_PAGES {
            let next = i.to_le_bytes().to_vec();
            rpc.pages
                .insert(cursor, (vec![cell(1, vec![])], next.clone()));
            cursor = next;
        }
        let registered = BTreeSet::from([hash]);
        rpc.pages.insert(cursor.clone(), (vec![], vec![]));
        let complete = scan_backlog(&rpc, &[0xC1; 32], ScriptHashType::Type, &registered).unwrap();
        assert!(complete[&hash].is_empty());
        rpc.pages
            .insert(cursor, (vec![cell(2, cid_args(hash))], vec![]));
        let error = scan_backlog(&rpc, &[0xC1; 32], ScriptHashType::Type, &registered).unwrap_err();
        assert!(matches!(error, RpcError::Unavailable(ref msg) if msg.contains("page budget")));
    }

    #[test]
    fn scan_advances_past_live_matches_at_the_budget_boundary() {
        let process = [0x11; 32];
        let rpc = PageRpc {
            pages: std::collections::HashMap::from([
                (
                    vec![],
                    (
                        vec![cell(1, cid_args(process)), cell(2, cid_args([0x22; 32]))],
                        vec![2],
                    ),
                ),
                (vec![2], (vec![cell(3, cid_args(process))], vec![3])),
                (vec![3], (vec![cell(4, cid_args(process))], vec![])),
            ]),
            ..Default::default()
        };
        let scan = |after: &[u8]| {
            scan_intentions_for_process(
                &rpc,
                &[0xC1; 32],
                ScriptHashType::Type,
                &process,
                Order::Asc,
                after,
                2,
            )
            .unwrap()
        };
        let first = scan(&[]);
        assert_eq!(first.items.len(), 2);
        assert_eq!(first.next_cursor, vec![3]);
        assert!(!first.exhausted);
        let second = scan(&first.next_cursor);
        assert_eq!(second.items[0].out_point, op(4));
        assert!(second.exhausted);
        assert_eq!(rpc.data_free_calls.get(), 0);
    }

    #[test]
    fn scan_errors_when_indexer_cursor_does_not_advance() {
        let process = [0x11; 32];
        let cid = [0xC1; 32];
        let rpc = PageRpc {
            pages: std::collections::HashMap::from([(
                b"stuck".to_vec(),
                (vec![cell(1, cid_args(process))], b"stuck".to_vec()),
            )]),
            ..Default::default()
        };
        let err = scan_intentions_for_process(
            &rpc,
            &cid,
            ScriptHashType::Type,
            &process,
            Order::Asc,
            b"stuck",
            10,
        )
        .expect_err("stuck cursor");
        assert!(
            matches!(err, crate::rpc::RpcError::Unavailable(ref m) if m.contains("did not advance")),
            "{err:?}"
        );
    }
}
