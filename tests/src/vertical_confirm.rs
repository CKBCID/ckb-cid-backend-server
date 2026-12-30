#[cfg(test)]
mod tests {
    use cid_backend_core::digest_loop::{
        DigestLoop, LoopConfig, NopClock, ProcessStatus, WorkerCommand, WorkerCommands,
    };
    use cid_backend_core::rpc::{out_point_key, script_hash32, Rpc, TxStatus};
    use ckb_types::core::ScriptHashType;
    use ckb_types::prelude::*;
    use std::time::Duration;

    use crate::fake_rpc::FakeRpc;
    use crate::helpers::{
        distinct_intention_cell, intention_cell, loop_with_resolver, process_cell,
        process_type_script, CID_CODE,
    };
    use crate::scripted_ssri::ScriptedSsri;

    fn cfg(depth: u64) -> LoopConfig {
        LoopConfig {
            cid_code_hash: CID_CODE,
            hash_type: ScriptHashType::Type,
            poll_interval: Duration::from_secs(1),
            extra_cell_deps: vec![crate::helpers::placeholder_code_dep()],
            type_id_code_deps: vec![],
            confirmation_depth: depth,
            extra_scan_locks: vec![],
            refund_policy: Default::default(),
            max_assembled_tx_bytes: 512 * 1024,
            tick_scan_page_limit: 50,
            tick_scan_max_pages: 2_000,
            tick_scan_time_budget: Duration::from_secs(60),
            tick_scan_max_memory_bytes: 64 * 1024 * 1024,
        }
    }

    #[test]
    fn confirmation_depth_holds_occupancy_until_depth_met() {
        let rpc = FakeRpc::new();
        rpc.defer_commit();
        let ts = process_type_script(21);
        let hash = script_hash32(&ts);
        let proc = process_cell(21, 400_0000_0000, vec![0x7f, b'E', b'L', b'F', 21]);
        rpc.insert_cell(proc.clone());
        for i in 1..=4 {
            rpc.insert_cell(distinct_intention_cell(i, hash, 100_0000_0000));
        }
        let mut loop_ = loop_with_resolver(rpc, ScriptedSsri::mimic((2, 2)), cfg(3), 21);

        let first = loop_.tick();
        assert_eq!(first.submitted, 1);
        loop_
            .rpc()
            .insert_cell(distinct_intention_cell(5, hash, 100_0000_0000));
        let tx_hash = loop_.rpc().submitted()[0].hash();
        loop_.rpc().commit_pending(&tx_hash);
        assert!(matches!(
            loop_.rpc().get_transaction_status(&tx_hash).unwrap(),
            TxStatus::Committed {
                block_number: 0,
                ..
            }
        ));

        let sent = first.processes[&hash].transactions.oldest_pending.unwrap();
        let mut commit_time = None;
        for i in 0..2 {
            let report = loop_.tick();
            let tx = &report.processes[&hash].transactions;
            assert_eq!(tx.confirming, 1);
            assert_eq!(tx.oldest_pending, Some(sent));
            assert_eq!(tx.commit_times.len(), usize::from(i == 0));
            if i == 0 {
                commit_time = Some(tx.commit_times[0]);
            }
            assert!(tx.confirmation_times.is_empty());
            assert_eq!(report.submitted, 0, "tick {i}: depth 3 not met");
            assert_eq!(loop_.rpc().submitted().len(), 1);
            assert!(
                loop_
                    .state()
                    .submit
                    .as_ref()
                    .unwrap()
                    .pending_occupies(&proc.out_point),
                "Process occupancy must hold until confirmation depth"
            );
            assert!(loop_
                .state()
                .submit
                .as_ref()
                .unwrap()
                .in_flight
                .contains(&out_point_key(&proc.out_point)));
            loop_.rpc().advance_tip(1);
        }

        let settled = loop_.tick();
        let tx = &settled.processes[&hash].transactions;
        assert_eq!(tx.confirming, 0);
        assert!(tx.commit_times.is_empty());
        assert_eq!(tx.confirmation_times.len(), 1);
        assert!(tx.confirmation_times[0] >= commit_time.unwrap());
        assert_eq!(
            settled.submitted, 1,
            "depth met: next digest_ok may proceed"
        );
        assert_eq!(loop_.rpc().submitted().len(), 2);
        assert!(!loop_
            .state()
            .submit
            .as_ref()
            .unwrap()
            .pending
            .contains_key(tx_hash.as_slice()));
        let tx2_process = loop_.rpc().submitted()[1]
            .inputs()
            .get(loop_.rpc().submitted()[1].inputs().len() - 1)
            .unwrap()
            .previous_output();
        assert_eq!(
            tx2_process.tx_hash(),
            tx_hash,
            "after settlement, next digest_ok spends Process recreate"
        );
    }

    #[test]
    fn noncanonical_inclusion_and_rpc_failure_cannot_settle_or_duplicate_samples() {
        let rpc = FakeRpc::new();
        let hash = script_hash32(&process_type_script(21));
        rpc.insert_block_hash(0, [1; 32]);
        rpc.insert_cell(process_cell(21, 400_0000_0000, vec![]));
        rpc.insert_cell(intention_cell(1, hash, 100_0000_0000));
        let mut digest = loop_with_resolver(rpc, ScriptedSsri::mimic((1, 2)), cfg(1), 21);
        assert_eq!(digest.tick().submitted, 1);

        digest.rpc().insert_block_hash(0, [2; 32]);
        let fork = digest.tick();
        let tx = &fork.processes[&hash].transactions;
        assert_eq!(tx.commit_times.len(), 1);
        assert_eq!(tx.confirming, 0);
        assert!(tx.confirmation_times.is_empty());
        assert!(tx.oldest_pending.is_some());

        digest.rpc().fail_status_queries();
        let unavailable = digest.tick();
        let pending = &unavailable.processes[&hash].transactions;
        assert!(pending.commit_times.is_empty() && pending.confirmation_times.is_empty());
        assert_eq!(pending.oldest_pending, tx.oldest_pending);
        assert_eq!((pending.dropped, pending.reorged), (0, 0));

        digest.rpc().restore_status_queries();
        digest.rpc().insert_block_hash(0, [1; 32]);
        let recovered = digest.tick();
        let settled = &recovered.processes[&hash].transactions;
        assert!(settled.commit_times.is_empty());
        assert_eq!(settled.confirmation_times.len(), 1);
        assert!(settled.oldest_pending.is_none());
        assert_eq!(
            digest.tick().processes[&hash].transactions,
            Default::default()
        );
    }

    #[test]
    fn stale_tip_after_status_does_not_settle_committed_tx() {
        let rpc = FakeRpc::new();
        rpc.defer_commit();
        let ts = process_type_script(22);
        let hash = script_hash32(&ts);
        let proc = process_cell(22, 400_0000_0000, vec![0x7f, b'E', b'L', b'F', 22]);
        rpc.insert_cell(proc.clone());
        for i in 1..=4 {
            rpc.insert_cell(distinct_intention_cell(i, hash, 100_0000_0000));
        }
        let mut loop_ = loop_with_resolver(rpc, ScriptedSsri::mimic((2, 2)), cfg(10), 22);

        let first = loop_.tick();
        assert_eq!(first.submitted, 1);
        loop_
            .rpc()
            .insert_cell(distinct_intention_cell(5, hash, 100_0000_0000));
        let tx_hash = loop_.rpc().submitted()[0].hash();
        loop_.rpc().set_tip(89);
        loop_.rpc().commit_pending(&tx_hash);
        assert!(matches!(
            loop_.rpc().get_transaction_status(&tx_hash).unwrap(),
            TxStatus::Committed {
                block_number: 89,
                ..
            }
        ));
        loop_.rpc().set_tip(100);
        loop_.rpc().rewind_tip_on_next_status(90);

        let attempts_before = loop_.rpc().submit_attempts();
        let orig_key = tx_hash.as_slice().to_vec();
        let rewind_tick = loop_.tick();
        let process = &rewind_tick.processes[&hash];
        assert!(rewind_tick.scan_ok);
        assert_eq!(process.status, ProcessStatus::PendingUnavailable);
        assert!(process.last_error.is_some());
        assert!(process.transactions.confirmation_times.is_empty());
        assert_eq!(
            rewind_tick.submitted, 0,
            "stale tip 100 vs rewind-to-90 must not release occupancy for another digest"
        );
        assert!(
            loop_
                .state()
                .submit
                .as_ref()
                .unwrap()
                .pending
                .contains_key(&orig_key),
            "Committed(89) with tip 90 and depth 10 must stay pending"
        );
        assert!(
            loop_
                .state()
                .submit
                .as_ref()
                .unwrap()
                .pending_occupies(&proc.out_point),
            "Process occupancy must be held (Unavailable-style) across a tip rewind"
        );
        assert_eq!(
            loop_.rpc().submit_attempts(),
            attempts_before,
            "no extra digest may be submitted on the rewind tick"
        );
        assert_eq!(loop_.rpc().tip(), 90);

        loop_.rpc().set_tip(98);
        let settled = loop_.tick();
        let process = &settled.processes[&hash];
        assert_eq!(process.status, ProcessStatus::Healthy);
        assert_eq!(process.transactions.confirmation_times.len(), 1);
        assert_eq!(
            settled.submitted, 1,
            "once confirmations reach depth, occupancy releases and leftover work submits"
        );
        assert!(!loop_
            .state()
            .submit
            .as_ref()
            .unwrap()
            .pending
            .contains_key(&orig_key));
        assert_eq!(loop_.rpc().submitted().len(), 2);
    }

    #[test]
    fn commit_above_tip_keeps_process_unhealthy_until_canonical_check() {
        let rpc = FakeRpc::new();
        let hash = script_hash32(&process_type_script(21));
        rpc.set_tip(89);
        rpc.insert_cell(process_cell(21, 400_0000_0000, vec![]));
        rpc.insert_cell(intention_cell(1, hash, 100_0000_0000));
        let mut digest = loop_with_resolver(rpc, ScriptedSsri::mimic((1, 2)), cfg(2), 21);
        assert_eq!(digest.tick().submitted, 1);

        // Both tip reads agree, but the reported commit is still ahead of them.
        digest.rpc().set_tip(88);
        for _ in 0..2 {
            let tick = digest.tick();
            let process = &tick.processes[&hash];
            assert!(tick.scan_ok);
            assert_eq!(process.status, ProcessStatus::PendingUnavailable);
            assert!(process.last_error.is_some());
            assert_eq!(process.pending_in_flight, 1);
            assert_eq!(process.transactions.confirming, 0);
            assert!(process.transactions.confirmation_times.is_empty());
        }

        digest.rpc().set_tip(89);
        let recovered = digest.tick();
        let process = &recovered.processes[&hash];
        assert_eq!(process.status, ProcessStatus::Healthy);
        assert!(process.last_error.is_none());
        assert_eq!(process.transactions.confirming, 1);
        assert!(process.transactions.confirmation_times.is_empty());

        digest.rpc().set_tip(90);
        let settled = digest.tick();
        let process = &settled.processes[&hash];
        assert_eq!(process.pending_in_flight, 0);
        assert_eq!(process.transactions.confirmation_times.len(), 1);
    }

    fn process_for_delete(
        delete_on_intention: Option<u8>,
    ) -> (DigestLoop<FakeRpc, NopClock, ScriptedSsri>, [u8; 32]) {
        use crate::helpers::{fixture_process_entry, out_point, register_fixture};
        use cid_backend_core::workers::WorkerPool;
        use std::sync::Arc;

        let rpc = Arc::new(FakeRpc::new());
        let cmds = Arc::new(WorkerCommands::default());
        let hash = fixture_process_entry(21).identity_type_hash;
        let mut ssri = ScriptedSsri::mimic((1, 1));
        if let Some(id) = delete_on_intention {
            let commands = cmds.clone();
            let target = out_point(id, 0);
            // Queue DELETE during assembly, then allow the valid draft to reach admission.
            ssri = ssri.with_assembly_error(move |inputs, _| {
                if inputs.contains(&target) {
                    assert!(commands.enqueue(WorkerCommand::delete(hash)));
                }
                None
            });
        }
        let ssri = Arc::new(ssri);
        let workers = WorkerPool::new(rpc.clone(), ssri.clone());
        rpc.insert_cell(process_cell(21, 400_0000_0000, vec![]));
        rpc.insert_cell(crate::helpers::distinct_intention_cell(
            1,
            hash,
            100_0000_0000,
        ));
        rpc.insert_cell(crate::helpers::distinct_intention_cell(
            2,
            hash,
            100_0000_0000,
        ));
        let mut loop_ = DigestLoop::with_workers(rpc, NopClock, ssri, cfg(1), workers, Some(cmds));
        register_fixture(&mut loop_, 21);
        (loop_, hash)
    }

    fn deleting_process() -> (DigestLoop<FakeRpc, NopClock, ScriptedSsri>, [u8; 32]) {
        let (mut loop_, hash) = process_for_delete(None);
        assert_eq!(loop_.tick().submitted, 1);
        assert!(loop_
            .worker_cmds()
            .unwrap()
            .enqueue(WorkerCommand::delete(hash)));
        (loop_, hash)
    }

    #[test]
    fn delete_during_assembly_cancels_submission_without_failing_the_worker() {
        let (mut digest, hash) = process_for_delete(Some(1));
        let tick = digest.tick();
        let process = &tick.processes[&hash];
        assert_eq!(digest.rpc().dry_run_attempts(), 1);
        assert_eq!(digest.rpc().submit_attempts(), 0);
        assert_eq!(process.skipped, 2);
        assert_eq!(process.status, ProcessStatus::Updating);
        assert!(process.last_error.is_none());
        assert!(tick.last_error.is_none());
        assert!(digest.tick().processes.is_empty());
    }

    #[test]
    fn delete_during_assembly_preserves_an_earlier_pending_failure() {
        let (mut digest, hash) = process_for_delete(Some(3));
        assert_eq!(digest.tick().submitted, 1);
        digest
            .rpc()
            .insert_cell(crate::helpers::distinct_intention_cell(
                3,
                hash,
                100_0000_0000,
            ));
        // The state has advanced again, so the first transaction no longer occupies it.
        let rpc = digest.rpc();
        let mut state = rpc.get_live_process_by_type_hash(&hash).unwrap().unwrap();
        rpc.consume(&state.out_point);
        state.out_point = crate::helpers::out_point(0x51, 0);
        rpc.insert_cell(state);
        rpc.fail_status_queries();

        let tick = digest.tick();
        let process = &tick.processes[&hash];
        assert_eq!(digest.rpc().dry_run_attempts(), 2);
        assert_eq!(digest.rpc().submit_attempts(), 1);
        assert_eq!(process.skipped, 1);
        assert_eq!(process.pending_in_flight, 1);
        assert_eq!(process.status, ProcessStatus::PendingUnavailable);
        assert!(process
            .last_error
            .as_deref()
            .unwrap()
            .contains("injected status unavailable"));
        assert_eq!(tick.last_error, process.last_error);

        digest.rpc().restore_status_queries();
        let recovered = digest.tick();
        assert_eq!(recovered.processes[&hash].status, ProcessStatus::Updating);
        assert_eq!(recovered.processes[&hash].pending_in_flight, 0);
        assert!(digest.tick().processes.is_empty());
        assert_eq!(digest.rpc().submit_attempts(), 1);
    }

    #[test]
    fn delete_after_submission_admission_keeps_the_submitted_transaction() {
        let (mut digest, hash) = process_for_delete(None);
        let commands = digest.worker_cmds().unwrap();
        digest.rpc().after_next_submit(move || {
            assert!(commands.enqueue(WorkerCommand::delete(hash)));
        });

        let sent = digest.tick();
        let process = &sent.processes[&hash];
        assert_eq!(process.submitted, 1);
        assert_eq!(process.pending_in_flight, 1);
        assert!(process.last_error.is_none());

        let drained = digest.tick();
        let process = &drained.processes[&hash];
        assert_eq!(process.status, ProcessStatus::Updating);
        assert_eq!(process.transactions.confirmation_times.len(), 1);
        assert!(digest.tick().processes.is_empty());
        assert_eq!(digest.rpc().submit_attempts(), 1);
    }

    #[test]
    fn delete_drains_pending_without_starting_another_batch() {
        let (mut loop_, hash) = deleting_process();
        let draining = loop_.tick();
        assert_eq!(draining.processes[&hash].status, ProcessStatus::Updating);
        assert_eq!(draining.submitted, 0);
        assert_eq!(loop_.tick().submitted, 0);
        assert!(!loop_.workers().contains(&hash));
        assert_eq!(loop_.rpc().submitted().len(), 1);
    }

    #[test]
    fn deferred_delete_reports_pending_failures_until_recovery_without_resubmitting() {
        let (mut loop_, hash) = deleting_process();
        loop_.rpc().fail_status_queries();
        for _ in 0..2 {
            let tick = loop_.tick();
            let process = &tick.processes[&hash];
            assert_eq!(process.status, ProcessStatus::PendingUnavailable);
            assert!(process
                .last_error
                .as_deref()
                .unwrap()
                .contains("pending status"));
            assert_eq!(process.pending_in_flight, 1);
            assert!(process.transactions.confirmation_times.is_empty());
            assert_eq!(tick.submitted, 0);
        }

        loop_.rpc().restore_status_queries();
        loop_.rpc().set_tip(100);
        loop_.rpc().rewind_tip_on_next_status(90);
        let rewind = loop_.tick();
        let process = &rewind.processes[&hash];
        assert_eq!(process.status, ProcessStatus::PendingUnavailable);
        assert_eq!(process.pending_in_flight, 1);
        assert!(process.transactions.confirmation_times.is_empty());
        assert_eq!(rewind.submitted, 0);

        let recovered = loop_.tick();
        let process = &recovered.processes[&hash];
        assert_eq!(process.status, ProcessStatus::Updating);
        assert!(process.last_error.is_none());
        assert_eq!(process.pending_in_flight, 0);
        assert_eq!(process.transactions.confirmation_times.len(), 1);
        assert_eq!(recovered.submitted, 0);
        assert_eq!(loop_.tick().submitted, 0);
        assert!(!loop_.workers().contains(&hash));
        assert_eq!(loop_.rpc().submitted().len(), 1);
    }
}
