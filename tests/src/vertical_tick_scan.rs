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
    use cid_backend_core::HANDLE_ASSEMBLE_NOW;
    use ckb_types::prelude::*;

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
