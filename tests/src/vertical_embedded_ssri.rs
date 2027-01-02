//! End-to-end worker tick with the real example Process (EmbeddedSsri / ckb-vm):
//! submit = guest `Process.assemble` + host-merged execution `cell_deps` +
//! post-merge Process recreate fee top-up (witnesses unchanged).

#[cfg(test)]
#[path = "../fixtures/legacy_ssri.rs"]
mod legacy_ssri;

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use cid_backend_core::digest_loop::{DigestLoop, NopClock};
    use cid_backend_core::process::ProcessResolver;
    use cid_backend_core::rpc::script_hash32;
    use cid_backend_core::ssri::{SsriError, SsriHost};
    use cid_intention_filter::{BatchPlan, HandleRequest};
    use cid_process_executor::{AssembledTx, MockHost};
    use cid_protocol::{CidArgs, Payload};
    use ckb_types::packed::{Byte32, Transaction};
    use ckb_types::prelude::*;

    use crate::fake_rpc::FakeRpc;
    use crate::helpers::{
        default_loop_config, fixture_process_entry, intention_cell, placeholder_code_dep,
        process_cell, process_type_script, user_lock,
    };

    fn load_example_binary() -> Option<Vec<u8>> {
        if let Ok(path) = std::env::var("CID_PROCESS_EXAMPLE_PATH") {
            if let Ok(bytes) = std::fs::read(&path) {
                if bytes.len() >= 4 && bytes[0] == 0x7f && &bytes[1..4] == b"ELF" {
                    return Some(bytes);
                }
            }
        }
        let path = concat!(env!("CARGO_MANIFEST_DIR"), "/fixtures/cid_process_example");
        let bytes = std::fs::read(path).ok()?;
        if bytes.len() >= 4 && bytes[0] == 0x7f && &bytes[1..4] == b"ELF" {
            Some(bytes)
        } else {
            None
        }
    }

    /// Records the last successful assemble molecule bytes for byte-identical checks.
    struct RecordingSsri {
        inner: super::legacy_ssri::LegacySsri,
        last: Mutex<Option<Vec<u8>>>,
    }

    impl RecordingSsri {
        fn new() -> Self {
            Self {
                inner: super::legacy_ssri::LegacySsri,
                last: Mutex::new(None),
            }
        }

        fn last_assembled(&self) -> Option<Vec<u8>> {
            self.last.lock().unwrap().clone()
        }
    }

    impl SsriHost for RecordingSsri {
        fn new_context(&self, binary: &[u8]) -> Result<Vec<u8>, SsriError> {
            self.inner.new_context(binary)
        }

        fn get_batch_plan(&self, binary: &[u8]) -> Result<BatchPlan, SsriError> {
            self.inner.get_batch_plan(binary)
        }

        fn handle(&self, binary: &[u8], request: &HandleRequest) -> Result<Vec<u8>, SsriError> {
            self.inner.handle(binary, request)
        }

        fn assemble(
            &self,
            binary: &[u8],
            context: &[u8],
            host: MockHost,
        ) -> Result<Option<AssembledTx>, SsriError> {
            let assembled = self.inner.assemble(binary, context, host)?;
            if let Some(ref tx) = assembled {
                *self.last.lock().unwrap() = Some(tx.as_molecule_bytes().to_vec());
            }
            Ok(assembled)
        }
    }

    #[test]
    fn embedded_ssri_worker_submits_merged_deps_with_fee_top_up() {
        let Some(bin) = load_example_binary() else {
            eprintln!("cid_process_example missing; skipping embedded SSRI e2e");
            return;
        };

        let rpc = FakeRpc::new();
        rpc.set_tip(0);
        rpc.insert_block_hash(0, [0xAB; 32]);
        let ts = process_type_script(1);
        let hash = script_hash32(&ts);
        let mut intent = intention_cell(1, hash, 600_0000_0000);
        let user = user_lock();
        let payload = Payload::from_script(&user).unwrap();
        let args = CidArgs::new(hash, user, payload).encode().unwrap();
        let lock = intent.lock().as_builder().args(args.pack()).build();
        intent.output = intent.output.as_builder().lock(lock).build();
        // Capacity must leave room for Process fee = floor((len+4)*1000/1000).
        let proc = process_cell(1, 500_0000_0000, vec![]);
        rpc.insert_cell(intent);
        rpc.insert_cell(proc);

        let entry = fixture_process_entry(1);
        let mut loop_ = DigestLoop::new_with_resolver(
            rpc,
            NopClock,
            RecordingSsri::new(),
            default_loop_config(),
            ProcessResolver::for_entry(entry).with_fallback_binary(bin),
        );

        let report = loop_.tick();
        assert_eq!(
            report.submitted, 1,
            "expected digest_ok submit: {:?}",
            report.last_error
        );
        let submitted = loop_.rpc().submitted();
        assert_eq!(submitted.len(), 1);
        let assembled = loop_
            .ssri()
            .last_assembled()
            .expect("assemble must have recorded molecule bytes");
        let guest = Transaction::from_slice(&assembled).expect("guest assemble molecule");
        assert!(guest.raw().cell_deps().is_empty());
        // Fallback binary has no on-chain code cell. Only the fixture's
        // configured code dependency should be added to the guest transaction,
        // plus the creating-block header dep of the spent Intention — the host
        // attaches it (`rpc.insert_block_hash(0, [0xAB; 32])` above) because a
        // Process lock may read it with `load_header(index, Source::Input)`.
        let raw = guest
            .raw()
            .as_builder()
            .cell_deps(vec![placeholder_code_dep()].pack())
            .header_deps(vec![Byte32::from_slice(&[0xAB; 32]).unwrap()].pack())
            .build();
        let merged = guest.as_builder().raw(raw).build();
        let expected_fee = merged.as_slice().len() as u64 + 4;
        let mut outputs: Vec<_> = merged.raw().outputs().into_iter().collect();
        outputs[0] = outputs[0]
            .clone()
            .as_builder()
            .capacity((500_0000_0000u64 - expected_fee).pack())
            .build();
        let raw = merged.raw().as_builder().outputs(outputs.pack()).build();
        let expected = merged.as_builder().raw(raw).build();
        // Includes version, witnesses, dependency order and all non-fee fields.
        assert_eq!(submitted[0].data().as_slice(), expected.as_slice());
        assert_eq!(
            submitted[0].witnesses().len(),
            submitted[0].inputs().len(),
            "one witness per input; backend fills nothing"
        );
        let proc_out_cap: u64 = submitted[0].outputs().get(0).unwrap().capacity().unpack();
        let required = (submitted[0].data().as_slice().len() as u64).saturating_add(4);
        assert_eq!(
            500_0000_0000 - proc_out_cap,
            required,
            "recreate must pay final-size fee after cell_deps merge"
        );
    }

    #[test]
    fn embedded_assemble_reuses_one_live_cell_lookup_per_out_point() {
        let Some(bin) = load_example_binary() else {
            eprintln!("cid_process_example missing; skipping embedded SSRI e2e");
            return;
        };

        let rpc = FakeRpc::new();
        rpc.set_tip(0);
        rpc.insert_block_hash(0, [0xAB; 32]);
        let ts = process_type_script(1);
        let hash = script_hash32(&ts);
        let mut intent = intention_cell(1, hash, 600_0000_0000);
        let user = user_lock();
        let payload = Payload::from_script(&user).unwrap();
        let args = CidArgs::new(hash, user, payload).encode().unwrap();
        let lock = intent.lock().as_builder().args(args.pack()).build();
        intent.output = intent.output.as_builder().lock(lock).build();
        let intent_op = intent.out_point.clone();
        let proc = process_cell(1, 500_0000_0000, vec![]);
        let proc_op = proc.out_point.clone();
        rpc.insert_cell(intent);
        rpc.insert_cell(proc);

        let entry = fixture_process_entry(1);
        let mut loop_ = DigestLoop::new_with_resolver(
            rpc,
            NopClock,
            super::legacy_ssri::LegacySsri,
            default_loop_config(),
            ProcessResolver::for_entry(entry).with_fallback_binary(bin),
        );

        let _ = loop_.rpc().take_live_cell_reads();
        let report = loop_.tick();
        assert_eq!(report.submitted, 1, "{:?}", report.last_error);
        let reads = loop_.rpc().take_live_cell_reads();
        assert_eq!(
            reads.get(&intent_op).copied().unwrap_or(0),
            1,
            "assemble session must share one get_live_cell for the Intention: {reads:?}"
        );
        assert_eq!(
            reads.get(&proc_op).copied().unwrap_or(0),
            2,
            "Process resolve rechecks the state cell, then assemble shares one lookup: {reads:?}"
        );
    }
}
