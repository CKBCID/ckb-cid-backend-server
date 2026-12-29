//! Best-effort Indexer sampling. Workers never share a scan cursor with this job.

use crate::observe::now_ms;
use cid_backend_core::{
    scan_backlog, CidLockIdentity, HostQueryRpc, Rpc, RpcError, SsriHost, WorkerPool,
};
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::mpsc::{self, Receiver, TryRecvError};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

const REFRESH: Duration = Duration::from_secs(30);
type LiveKeys = BTreeMap<[u8; 32], HashSet<Vec<u8>>>;

struct Scan {
    completed_at: Instant,
    sampled_at_ms: u64,
    live: Result<LiveKeys, RpcError>,
}

pub struct BacklogSample {
    pub completed_at: Instant,
    pub sampled_at_ms: u64,
    pub counts: BTreeMap<[u8; 32], u64>,
}

pub struct BacklogSampler {
    cid: CidLockIdentity,
    pending: Option<Receiver<Scan>>,
    last_attempt: Option<Instant>,
    sample: Option<BacklogSample>,
}

impl BacklogSampler {
    pub fn new(cid: CidLockIdentity) -> Self {
        Self {
            cid,
            pending: None,
            last_attempt: None,
            sample: None,
        }
    }

    fn unavailable(&mut self, reason: &'static str) {
        self.sample = None;
        self.last_attempt = Some(Instant::now());
        tracing::warn!(target: "cid_backend", event = "backlog.unavailable", reason);
    }

    /// Called after all workers finish their tick. Only the completed result
    /// touches worker state. The background thread holds an RPC client alone.
    pub fn poll<R, S>(&mut self, workers: &WorkerPool<R, S>) -> Option<&BacklogSample>
    where
        R: Rpc + HostQueryRpc + Send + Sync + 'static,
        S: SsriHost + Send + Sync + 'static,
    {
        let hashes = workers.hashes();
        if self
            .sample
            .as_ref()
            .is_some_and(|s| !s.counts.keys().eq(&hashes))
        {
            self.sample = None;
        }
        if let Some(pending) = &self.pending {
            let result = pending.try_recv();
            if matches!(result, Err(TryRecvError::Empty)) {
                return self.sample.as_ref();
            }
            self.pending = None;
            match result {
                Ok(Scan {
                    live: Ok(live),
                    completed_at,
                    sampled_at_ms,
                }) if live.keys().eq(&hashes) => {
                    let mut counts = BTreeMap::new();
                    for (hash, keys) in live {
                        let worker = workers.get(&hash)?;
                        let held =
                            worker.with_state(|s| keys.intersection(&s.submit.in_flight).count());
                        counts.insert(hash, (keys.len() - held) as u64);
                    }
                    self.last_attempt = Some(completed_at);
                    self.sample = Some(BacklogSample {
                        completed_at,
                        sampled_at_ms,
                        counts,
                    });
                }
                Ok(Scan { live: Ok(_), .. }) => self.unavailable("worker_set_changed"),
                Ok(Scan { live: Err(_), .. }) => self.unavailable("scan_failed"),
                Err(_) => self.unavailable("thread_exited"),
            }
        }

        if !hashes.is_empty() && !self.last_attempt.is_some_and(|t| t.elapsed() < REFRESH) {
            let registered: BTreeSet<_> = hashes.into_iter().collect();
            let cid = self.cid;
            let rpc = Arc::clone(workers.rpc());
            let (tx, rx) = mpsc::channel();
            let started = thread::Builder::new()
                .name("cid-backlog".into())
                .spawn(move || {
                    let live =
                        scan_backlog(rpc.as_ref(), &cid.code_hash, cid.hash_type, &registered);
                    let _ = tx.send(Scan {
                        live,
                        completed_at: Instant::now(),
                        sampled_at_ms: now_ms(),
                    });
                });
            match started {
                Ok(_) => self.pending = Some(rx),
                Err(_) => self.unavailable("thread_spawn"),
            }
        }
        self.sample.as_ref()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::CkbRpc;
    use cid_backend_core::{type_id_script_hash, EmbeddedSsri, ProcessEntry, TypeIdIdentity};
    use ckb_types::core::ScriptHashType;

    #[test]
    fn sample_subtracts_occupancy_and_discards_failures_and_old_worker_sets() {
        let mut sampler = BacklogSampler::new(CidLockIdentity::new([1; 32], ScriptHashType::Type));
        let mut workers = WorkerPool::new(Arc::new(CkbRpc::new("", "")), Arc::new(EmbeddedSsri));
        assert!(sampler.poll(&workers).is_none());
        assert!(sampler.pending.is_none());

        let hash = type_id_script_hash(&[2; 32]);
        workers
            .register(ProcessEntry {
                identity_type_hash: hash,
                identity: TypeIdIdentity::new([2; 32]),
                code: TypeIdIdentity::new([3; 32]),
                ssri_elf_path: None,
            })
            .unwrap();
        workers.get(&hash).unwrap().with_state_mut(|state| {
            state.submit.in_flight.extend([vec![1], vec![4]]);
        });
        let scan = || Scan {
            live: Ok(BTreeMap::from([(
                hash,
                HashSet::from([vec![1], vec![2], vec![3]]),
            )])),
            completed_at: Instant::now(),
            sampled_at_ms: 12345,
        };
        let (tx, rx) = mpsc::channel();
        sampler.pending = Some(rx);
        assert!(sampler.poll(&workers).is_none());
        tx.send(scan()).unwrap();
        assert_eq!(sampler.poll(&workers).unwrap().counts[&hash], 2);
        assert_eq!(sampler.poll(&workers).unwrap().sampled_at_ms, 12345);
        assert!(sampler.pending.is_none());

        let (tx, rx) = mpsc::channel();
        sampler.pending = Some(rx);
        tx.send(Scan {
            live: Err(RpcError::Unavailable("test".into())),
            ..scan()
        })
        .unwrap();
        assert!(sampler.poll(&workers).is_none());
        assert!(sampler.pending.is_none());

        let (tx, rx) = mpsc::channel();
        sampler.pending = Some(rx);
        tx.send(scan()).unwrap();
        workers.try_remove(&hash).unwrap();
        assert!(sampler.poll(&workers).is_none());
        assert!(sampler.pending.is_none());
    }
}
