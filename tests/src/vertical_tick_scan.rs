//! Digest-tick scan: full live set, HandleResult assemble flag, safety caps, cursor.

#[cfg(test)]
mod tests {
    use crate::fake_rpc::FakeRpc;
    use crate::helpers::{
        default_loop_config, distinct_intention_cell, loop_with_resolver, out_point, process_cell,
        process_type_script, CID_CODE,
    };
    use crate::scripted_ssri::{Mode, ScriptedSsri};
    use cid_backend_core::rpc::script_hash32;
    use cid_backend_core::scan::{decode_cells, intention_scan_bytes};
    use cid_backend_core::{Clock, DigestLoop, HANDLE_ASSEMBLE_NOW};
    use ckb_types::prelude::*;
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, Instant};

    fn setup(n_intentions: u8) -> FakeRpc {
        let rpc = FakeRpc::new();
        let ts = process_type_script(2);
        let hash = script_hash32(&ts);
        rpc.insert_cell(process_cell(
            2,
            400_0000_0000,
            vec![0x7f, b'E', b'L', b'F', 2],
        ));
        for i in 1..=n_intentions {
            rpc.insert_cell(distinct_intention_cell(i, hash, 100_0000_0000));
        }
        rpc
    }

    fn fed_outpoints(ssri: &ScriptedSsri) -> Vec<Vec<u8>> {
        let requests = ssri.filter_requests.lock().unwrap();
        let mut fed = Vec::new();
        for bytes in requests.iter() {
            let request: cid_intention_filter::HandleRequest =
                cid_intention_filter::decode_table(bytes).unwrap();
            fed.extend(request.intentions.into_iter().map(|cell| cell.out_point));
        }
        fed
    }

    #[test]
    fn full_scan_then_default_assemble() {
        let rpc = setup(5);
        // max_intentions=2 must not cut the tick; handle_size=2 only chunks calls.
        let mut loop_ =
            loop_with_resolver(rpc, ScriptedSsri::mimic((2, 2)), default_loop_config(), 2);
        let report = loop_.tick();
        assert_eq!(report.scanned, 5, "{:?}", report.last_error);
        assert_eq!(report.submitted, 1, "{:?}", report.last_error);
        let tx = &loop_.rpc().submitted()[0];
        assert_eq!(tx.inputs().len(), 6, "5 intentions + process");
        let expected: Vec<_> = (1..=5)
            .map(|i| out_point(i, 0).as_slice().to_vec())
            .collect();
        assert_eq!(fed_outpoints(loop_.ssri()), expected);
    }

    #[test]
    fn early_assemble_flag_stops_further_scanning() {
        let rpc = setup(5);
        let ssri = ScriptedSsri::mimic((2, 2)).with_assemble_on_handle(1, HANDLE_ASSEMBLE_NOW);
        let mut loop_ = loop_with_resolver(rpc, ssri, default_loop_config(), 2);
        let report = loop_.tick();
        assert_eq!(report.submitted, 1, "{:?}", report.last_error);
        let fed = fed_outpoints(loop_.ssri());
        assert_eq!(
            fed,
            vec![
                out_point(1, 0).as_slice().to_vec(),
                out_point(2, 0).as_slice().to_vec()
            ],
            "assemble=1 must stop before later live Intentions"
        );
        let remaining = loop_
            .rpc()
            .live_cells()
            .iter()
            .filter(|c| c.lock().code_hash().as_slice() == CID_CODE)
            .count();
        assert_eq!(remaining, 3);

        let second = loop_.tick();
        assert_eq!(second.submitted, 1, "{:?}", second.last_error);
        let remaining = loop_
            .rpc()
            .live_cells()
            .iter()
            .filter(|c| c.lock().code_hash().as_slice() == CID_CODE)
            .count();
        assert_eq!(remaining, 0, "next tick continues from the saved cursor");
    }

    #[test]
    fn safety_cap_without_assemble_flag_does_not_assemble() {
        let rpc = setup(5);
        let ssri = ScriptedSsri::mimic((2, 2));
        let mut config = default_loop_config();
        config.tick_scan_page_limit = 2;
        config.tick_scan_max_pages = 1;
        let mut loop_ = loop_with_resolver(rpc, ssri, config, 2);
        let report = loop_.tick();
        assert_eq!(report.submitted, 0, "{:?}", report.last_error);
        assert_eq!(report.scanned, 2);
        assert_eq!(
            loop_
                .rpc()
                .live_cells()
                .iter()
                .filter(|c| c.lock().code_hash().as_slice() == CID_CODE)
                .count(),
            5
        );
        assert_eq!(fed_outpoints(loop_.ssri()).len(), 2);
    }

    fn assert_capped_ticks<C: Clock>(mut loop_: DigestLoop<FakeRpc, C, ScriptedSsri>) {
        for last in [2, 4] {
            let report = loop_.tick();
            assert_eq!(report.scanned, 2, "{:?}", report.last_error);
            assert_eq!(report.submitted, 0);
            assert_eq!(*loop_.ssri().assemble_calls.lock().unwrap(), 0);
            let expected: Vec<_> = (1..=last)
                .map(|i| out_point(i, 0).as_slice().to_vec())
                .collect();
            assert_eq!(fed_outpoints(loop_.ssri()), expected);
        }
    }

    #[test]
    fn assemble_is_skipped_when_scan_budget_is_already_spent() {
        struct AssembleCapClock {
            calls: Arc<Mutex<usize>>,
            cap: Arc<Mutex<bool>>,
        }
        impl Clock for AssembleCapClock {
            fn sleep(&self, _: Duration) {}

            fn scan_clock(&self) -> Arc<dyn Fn() -> Instant + Send + Sync> {
                let calls = self.calls.clone();
                let cap = self.cap.clone();
                let start = Instant::now();
                Arc::new(move || {
                    if !*cap.lock().unwrap() {
                        return start;
                    }
                    let n = {
                        let mut calls = calls.lock().unwrap();
                        *calls += 1;
                        *calls
                    };
                    // Calls 1-3 cover tick start, scan start, and the first
                    // page budget check. Call 4 is the assemble gate.
                    if n >= 4 {
                        start + Duration::from_secs(2)
                    } else {
                        start
                    }
                })
            }
        }

        let ssri = ScriptedSsri::mimic((2, 2));
        let cap = Arc::new(Mutex::new(true));
        let clock = AssembleCapClock {
            calls: Arc::new(Mutex::new(0)),
            cap: cap.clone(),
        };
        let mut config = default_loop_config();
        config.tick_scan_time_budget = Duration::from_secs(1);
        let mut loop_ = DigestLoop::new(setup(5), clock, ssri, config);
        crate::helpers::register_fixture(&mut loop_, 2);
        let report = loop_.tick();
        assert_eq!(report.scanned, 5, "{:?}", report.last_error);
        assert_eq!(report.submitted, 0, "{:?}", report.last_error);
        assert_eq!(*loop_.ssri().assemble_calls.lock().unwrap(), 0);
        assert_eq!(fed_outpoints(loop_.ssri()).len(), 5);

        *cap.lock().unwrap() = false;
        let second = loop_.tick();
        assert_eq!(second.submitted, 1, "{:?}", second.last_error);
        assert_eq!(
            fed_outpoints(loop_.ssri()).len(),
            10,
            "skipped assemble must rescan the same live Intentions"
        );
    }

    #[test]
    fn assemble_budget_skip_rewinds_cursor_after_assemble_now() {
        struct AfterHandleClock {
            handles: Arc<Mutex<usize>>,
            cap: Arc<Mutex<bool>>,
        }
        impl Clock for AfterHandleClock {
            fn sleep(&self, _: Duration) {}

            fn scan_clock(&self) -> Arc<dyn Fn() -> Instant + Send + Sync> {
                let handles = self.handles.clone();
                let cap = self.cap.clone();
                let start = Instant::now();
                Arc::new(move || {
                    if *cap.lock().unwrap() && *handles.lock().unwrap() > 0 {
                        start + Duration::from_secs(2)
                    } else {
                        start
                    }
                })
            }
        }

        let ssri = ScriptedSsri::mimic((2, 2)).with_assemble_on_handle(1, HANDLE_ASSEMBLE_NOW);
        let cap = Arc::new(Mutex::new(true));
        let clock = AfterHandleClock {
            handles: ssri.handle_calls.clone(),
            cap: cap.clone(),
        };
        let mut config = default_loop_config();
        config.tick_scan_time_budget = Duration::from_secs(1);
        let mut loop_ = DigestLoop::new(setup(5), clock, ssri, config);
        crate::helpers::register_fixture(&mut loop_, 2);
        let first = loop_.tick();
        assert_eq!(first.submitted, 0, "{:?}", first.last_error);
        assert_eq!(*loop_.ssri().assemble_calls.lock().unwrap(), 0);
        assert_eq!(
            fed_outpoints(loop_.ssri()),
            vec![
                out_point(1, 0).as_slice().to_vec(),
                out_point(2, 0).as_slice().to_vec()
            ]
        );

        *cap.lock().unwrap() = false;
        let retry = loop_.tick();
        assert_eq!(retry.submitted, 1, "{:?}", retry.last_error);
        let fed = fed_outpoints(loop_.ssri());
        assert_eq!(
            &fed[2..4],
            &[
                out_point(1, 0).as_slice().to_vec(),
                out_point(2, 0).as_slice().to_vec()
            ],
            "rewound cursor must feed the same Intentions assemble_now selected: {fed:?}"
        );
    }

    // Each successful handle advances the worker clock by exactly one budget.
    struct HandleClock(Arc<Mutex<usize>>);
    impl Clock for HandleClock {
        fn sleep(&self, _: Duration) {}

        fn scan_clock(&self) -> Arc<dyn Fn() -> Instant + Send + Sync> {
            let calls = self.0.clone();
            let start = Instant::now();
            Arc::new(move || start + Duration::from_secs(*calls.lock().unwrap() as u64))
        }
    }

    #[test]
    fn consistently_slow_handles_still_submit_on_retry() {
        let ssri = ScriptedSsri::mimic((2, 2));
        let clock = HandleClock(ssri.handle_calls.clone());
        let mut config = default_loop_config();
        config.tick_scan_time_budget = Duration::from_secs(1);
        let mut loop_ = DigestLoop::new(setup(5), clock, ssri, config);
        crate::helpers::register_fixture(&mut loop_, 2);

        assert_eq!(loop_.tick().submitted, 0);
        assert_eq!(*loop_.ssri().assemble_calls.lock().unwrap(), 0);
        let first = fed_outpoints(loop_.ssri());
        assert_eq!(first.len(), 5);

        let retry = loop_.tick();
        assert_eq!(retry.submitted, 1, "{:?}", retry.last_error);
        assert_eq!(*loop_.ssri().assemble_calls.lock().unwrap(), 1);
        assert_eq!(&fed_outpoints(loop_.ssri())[first.len()..], first);
        assert_eq!(loop_.rpc().submitted()[0].inputs().len(), 6);
    }

    #[test]
    fn time_cap_skips_assembly_and_resumes_at_next_page() {
        let ssri = ScriptedSsri::mimic((2, 2));
        let clock = HandleClock(ssri.handle_calls.clone());
        let mut config = default_loop_config();
        config.tick_scan_page_limit = 2;
        config.tick_scan_time_budget = Duration::from_secs(1);
        let mut loop_ = DigestLoop::new(setup(5), clock, ssri, config);
        crate::helpers::register_fixture(&mut loop_, 2);
        assert_capped_ticks(loop_);
    }

    #[test]
    fn memory_cap_skips_assembly_and_resumes_at_next_page() {
        let rpc = setup(5);
        let mut config = default_loop_config();
        config.tick_scan_page_limit = 2;
        // All fixture Intentions are the same size. Allow exactly one full page.
        let item =
            distinct_intention_cell(1, script_hash32(&process_type_script(2)), 100_0000_0000);
        config.tick_scan_max_memory_bytes = 2 * intention_scan_bytes(&decode_cells(vec![item])[0]);
        assert_capped_ticks(loop_with_resolver(
            rpc,
            ScriptedSsri::mimic((2, 2)),
            config,
            2,
        ));
    }

    #[test]
    fn oversized_page_advances_in_chunks_without_partial_assembly() {
        let mut config = default_loop_config();
        config.tick_scan_page_limit = 2;
        config.tick_scan_max_memory_bytes = 1;
        let mut loop_ = loop_with_resolver(setup(5), ScriptedSsri::mimic((2, 1)), config, 2);

        for last in [2, 4] {
            let report = loop_.tick();
            assert_eq!(report.submitted, 0);
            assert_eq!(*loop_.ssri().assemble_calls.lock().unwrap(), 0);
            assert_eq!(*loop_.ssri().handle_calls.lock().unwrap(), last as usize);
            let expected: Vec<_> = (1..=last)
                .map(|i| out_point(i, 0).as_slice().to_vec())
                .collect();
            assert_eq!(fed_outpoints(loop_.ssri()), expected);
        }
        let report = loop_.tick();
        assert_eq!(report.submitted, 1, "{:?}", report.last_error);
        assert_eq!(fed_outpoints(loop_.ssri()).len(), 5);
    }

    #[test]
    fn invalid_assemble_value_is_an_error() {
        let rpc = setup(3);
        let ssri = ScriptedSsri::mimic((2, 2)).with_assemble_on_handle(1, 2);
        let mut loop_ = loop_with_resolver(rpc, ssri, default_loop_config(), 2);
        let report = loop_.tick();
        assert_eq!(report.submitted, 0);
        assert!(
            report
                .last_error
                .as_deref()
                .is_some_and(|e| e.contains("assemble=2")),
            "{:?}",
            report.last_error
        );
        assert_eq!(
            loop_
                .rpc()
                .live_cells()
                .iter()
                .filter(|c| c.lock().code_hash().as_slice() == CID_CODE)
                .count(),
            3
        );
    }

    #[test]
    fn cursor_continues_after_safety_cap() {
        let rpc = setup(5);
        let mut ssri = ScriptedSsri::mimic((2, 2));
        ssri.mode = Mode::AssembleNone;
        let mut config = default_loop_config();
        config.tick_scan_page_limit = 2;
        config.tick_scan_max_pages = 1;
        let mut loop_ = loop_with_resolver(rpc, ssri, config, 2);

        let first = loop_.tick();
        assert_eq!(first.submitted, 0);
        assert_eq!(first.scanned, 2);
        let first_fed = fed_outpoints(loop_.ssri());
        assert_eq!(
            first_fed,
            vec![
                out_point(1, 0).as_slice().to_vec(),
                out_point(2, 0).as_slice().to_vec()
            ]
        );

        let second = loop_.tick();
        assert_eq!(second.submitted, 0);
        assert_eq!(second.scanned, 2);
        let all_fed = fed_outpoints(loop_.ssri());
        assert_eq!(
            all_fed,
            vec![
                out_point(1, 0).as_slice().to_vec(),
                out_point(2, 0).as_slice().to_vec(),
                out_point(3, 0).as_slice().to_vec(),
                out_point(4, 0).as_slice().to_vec()
            ],
            "second tick must continue from the saved cursor"
        );

        let third = loop_.tick();
        assert_eq!(third.scanned, 1);
        let all_fed = fed_outpoints(loop_.ssri());
        assert_eq!(
            all_fed.last().unwrap(),
            &out_point(5, 0).as_slice().to_vec()
        );
    }
}
