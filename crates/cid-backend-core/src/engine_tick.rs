//! Focused unit coverage for the engine sequencer round helpers.

#[cfg(test)]
mod tests {
    use crate::host_query::no_rpc;
    use crate::ssri::{
        encode_handle_result, handle_intentions, validate_batch_plan, HandleResult, SsriError,
        SsriFailures, SsriHost, HANDLE_ASSEMBLE_CONTINUE, HANDLE_ASSEMBLE_NOW,
    };
    use cid_intention_filter::{BatchPlan, HandleRequest, Order};
    use cid_process_executor::{AssembledTx, MockHost};
    use cid_protocol::{CidArgs, Payload, Script as CidScript};
    use ckb_types::core::ScriptHashType;
    use ckb_types::packed::OutPoint;
    use ckb_types::prelude::*;
    use std::sync::Mutex;

    struct CountingSsri {
        handles: Mutex<usize>,
        chunks: Mutex<Vec<usize>>,
    }

    impl SsriHost for CountingSsri {
        fn new_context(&self, _: &[u8]) -> Result<Vec<u8>, SsriError> {
            Ok(vec![0x01])
        }

        fn get_batch_plan(&self, _: &[u8]) -> Result<BatchPlan, SsriError> {
            Ok(BatchPlan {
                max_intentions: 5,
                order: Order::Asc,
                handle_size: 2,
            })
        }

        fn handle(&self, _: &[u8], request: &HandleRequest) -> Result<Vec<u8>, SsriError> {
            *self.handles.lock().unwrap() += 1;
            self.chunks.lock().unwrap().push(request.intentions.len());
            let mut ctx = request.context.clone();
            ctx.extend_from_slice(&[request.intentions.len() as u8]);
            encode_handle_result(&HandleResult {
                context: ctx,
                assemble: HANDLE_ASSEMBLE_CONTINUE,
            })
        }

        fn assemble(
            &self,
            _: &[u8],
            context: &[u8],
            _: MockHost,
        ) -> Result<Option<AssembledTx>, SsriError> {
            if context.len() <= 1 {
                Ok(None)
            } else {
                Err(SsriError::Unusable("assemble not exercised".into()))
            }
        }
    }

    fn scanned(tag: u8) -> crate::scan::ScannedIntention {
        let user = CidScript {
            code_hash: [0x42; 32],
            hash_type: 1,
            args: vec![0xEE],
        };
        let payload = Payload::from_script(&user).unwrap();
        let args = CidArgs::new([0xAB; 32], user, payload);
        crate::scan::ScannedIntention {
            out_point: OutPoint::new_builder()
                .tx_hash([tag; 32].pack())
                .index(0u32.pack())
                .build(),
            capacity: 100,
            type_script: None,
            data: vec![],
            lock_args: args.encode().unwrap(),
            args,
            lock_code_hash: [0xC1; 32],
            lock_hash_type: ScriptHashType::Type,
            confirmation_block_number: 0,
        }
    }

    #[test]
    fn rejects_zero_batch_plan_fields() {
        validate_batch_plan(&BatchPlan {
            max_intentions: 0,
            order: Order::Asc,
            handle_size: 1,
        })
        .expect("max_intentions is not a tick scan cap");
        assert!(matches!(
            validate_batch_plan(&BatchPlan {
                max_intentions: 4,
                order: Order::Desc,
                handle_size: 0,
            }),
            Err(SsriError::Unusable(_))
        ));
        validate_batch_plan(&BatchPlan {
            max_intentions: 2,
            order: Order::Asc,
            handle_size: 3,
        })
        .expect("handle_size may exceed max_intentions");
        validate_batch_plan(&BatchPlan {
            max_intentions: 50,
            order: Order::Desc,
            handle_size: 5,
        })
        .unwrap();
    }

    #[test]
    fn order_matches_indexer_ids() {
        assert_eq!(Order::Asc.as_u64(), 0);
        assert_eq!(Order::Desc.as_u64(), 1);
    }

    #[test]
    fn handle_intentions_chunks_by_handle_size() {
        let ssri = CountingSsri {
            handles: Mutex::new(0),
            chunks: Mutex::new(Vec::new()),
        };
        let items: Vec<_> = (1..=5).map(scanned).collect();
        let mut failures = SsriFailures::default();
        let feed =
            handle_intentions(&ssri, no_rpc(), &[], vec![0x01], &items, 2, &mut failures).unwrap();
        assert_eq!(failures.iter().count(), 0);
        assert_eq!(*ssri.handles.lock().unwrap(), 3);
        assert_eq!(*ssri.chunks.lock().unwrap(), vec![2, 2, 1]);
        assert!(feed.any_handled);
        assert_eq!(feed.context, vec![0x01, 2, 2, 1]);
    }

    #[test]
    fn skipped_oversized_intention_is_not_a_failed_guest_call() {
        let ssri = CountingSsri {
            handles: Mutex::new(0),
            chunks: Mutex::new(Vec::new()),
        };
        let mut oversized = scanned(1);
        oversized.data = vec![0; crate::ssri::SSRI_HANDLE_ARGV_BUDGET];
        let items = [oversized, scanned(2)];
        let mut failures = SsriFailures::default();
        let feed =
            handle_intentions(&ssri, no_rpc(), &[], vec![0x01], &items, 1, &mut failures).unwrap();
        assert_eq!(*ssri.handles.lock().unwrap(), 1);
        assert_eq!(feed.skipped, 1);
        assert!(feed.any_handled);
        assert_eq!(failures.iter().count(), 0);
    }

    /// Grill 9.7 / 9.8 / 9.12: a failed handle skips exactly the Intentions it
    /// was given, keeps the context byte-identical, and the round continues.
    struct FailingSsri {
        fail_calls: &'static [usize],
        calls: Mutex<usize>,
    }

    impl SsriHost for FailingSsri {
        fn new_context(&self, _: &[u8]) -> Result<Vec<u8>, SsriError> {
            Ok(vec![0x01])
        }

        fn get_batch_plan(&self, _: &[u8]) -> Result<BatchPlan, SsriError> {
            Ok(BatchPlan {
                max_intentions: 5,
                order: Order::Asc,
                handle_size: 2,
            })
        }

        fn handle(&self, _: &[u8], request: &HandleRequest) -> Result<Vec<u8>, SsriError> {
            let mut calls = self.calls.lock().unwrap();
            *calls += 1;
            if self.fail_calls.contains(&*calls) {
                return Err(SsriError::Incompatible(21));
            }
            let mut ctx = request.context.clone();
            ctx.extend_from_slice(&[request.intentions.len() as u8]);
            encode_handle_result(&HandleResult {
                context: ctx,
                assemble: HANDLE_ASSEMBLE_CONTINUE,
            })
        }

        fn assemble(
            &self,
            _: &[u8],
            _: &[u8],
            _: MockHost,
        ) -> Result<Option<AssembledTx>, SsriError> {
            Err(SsriError::Unusable("assemble not exercised".into()))
        }
    }

    #[test]
    fn failed_handle_skips_only_its_own_intentions() {
        let ssri = FailingSsri {
            fail_calls: &[2],
            calls: Mutex::new(0),
        };
        let items: Vec<_> = (1..=5).map(scanned).collect();
        let mut failures = SsriFailures::default();
        let feed =
            handle_intentions(&ssri, no_rpc(), &[], vec![0x01], &items, 2, &mut failures).unwrap();
        assert_eq!(
            failures.iter().collect::<Vec<_>>(),
            [("handle", "incompatible", 1)]
        );
        // Three calls still ran; the second chunk was skipped, not the round.
        assert_eq!(*ssri.calls.lock().unwrap(), 3);
        assert!(feed.any_handled);
        assert_eq!(feed.skipped, 2);
        assert_eq!(feed.last_error, Some(SsriError::Incompatible(21)));
        // Context never changed by the failed call: only chunks 1 and 3 landed.
        assert_eq!(feed.context, vec![0x01, 2, 1]);
    }

    #[test]
    fn all_handles_skipped_reports_no_handled_call() {
        let ssri = FailingSsri {
            fail_calls: &[1, 2, 3],
            calls: Mutex::new(0),
        };
        let items: Vec<_> = (1..=5).map(scanned).collect();
        let mut failures = SsriFailures::default();
        let feed =
            handle_intentions(&ssri, no_rpc(), &[], vec![0x01], &items, 2, &mut failures).unwrap();
        // Count failed calls, not intentions or the aggregate skipped round.
        assert_eq!(
            failures.iter().collect::<Vec<_>>(),
            [("handle", "incompatible", 3)]
        );
        assert!(!feed.any_handled);
        assert_eq!(feed.skipped, 5);
        assert_eq!(feed.last_error, Some(SsriError::Incompatible(21)));
        assert_eq!(feed.context, vec![0x01], "context must stay untouched");
    }

    struct AssembleFlagSsri {
        assemble_on_call: usize,
        assemble_value: u8,
        calls: Mutex<usize>,
        chunks: Mutex<Vec<usize>>,
    }

    impl SsriHost for AssembleFlagSsri {
        fn new_context(&self, _: &[u8]) -> Result<Vec<u8>, SsriError> {
            Ok(vec![0x01])
        }

        fn get_batch_plan(&self, _: &[u8]) -> Result<BatchPlan, SsriError> {
            Ok(BatchPlan {
                max_intentions: 5,
                order: Order::Asc,
                handle_size: 2,
            })
        }

        fn handle(&self, _: &[u8], request: &HandleRequest) -> Result<Vec<u8>, SsriError> {
            let mut calls = self.calls.lock().unwrap();
            *calls += 1;
            self.chunks.lock().unwrap().push(request.intentions.len());
            let mut ctx = request.context.clone();
            ctx.extend_from_slice(&[request.intentions.len() as u8]);
            let assemble = if *calls == self.assemble_on_call {
                self.assemble_value
            } else {
                HANDLE_ASSEMBLE_CONTINUE
            };
            encode_handle_result(&HandleResult {
                context: ctx,
                assemble,
            })
        }

        fn assemble(
            &self,
            _: &[u8],
            _: &[u8],
            _: MockHost,
        ) -> Result<Option<AssembledTx>, SsriError> {
            Err(SsriError::Unusable("assemble not exercised".into()))
        }
    }

    #[test]
    fn early_assemble_flag_stops_further_handle_chunks() {
        let ssri = AssembleFlagSsri {
            assemble_on_call: 1,
            assemble_value: HANDLE_ASSEMBLE_NOW,
            calls: Mutex::new(0),
            chunks: Mutex::new(Vec::new()),
        };
        let items: Vec<_> = (1..=5).map(scanned).collect();
        let mut failures = SsriFailures::default();
        let feed =
            handle_intentions(&ssri, no_rpc(), &[], vec![0x01], &items, 2, &mut failures).unwrap();
        assert_eq!(*ssri.calls.lock().unwrap(), 1);
        assert_eq!(*ssri.chunks.lock().unwrap(), vec![2]);
        assert!(feed.assemble_now);
        assert_eq!(feed.handled.len(), 2);
        assert_eq!(feed.context, vec![0x01, 2]);
    }

    #[test]
    fn invalid_assemble_value_is_an_error() {
        let ssri = AssembleFlagSsri {
            assemble_on_call: 1,
            assemble_value: 2,
            calls: Mutex::new(0),
            chunks: Mutex::new(Vec::new()),
        };
        let items: Vec<_> = (1..=5).map(scanned).collect();
        let mut failures = SsriFailures::default();
        let err = handle_intentions(&ssri, no_rpc(), &[], vec![0x01], &items, 2, &mut failures)
            .expect_err("assemble values other than 0 or 1 must fail");
        assert!(matches!(err, SsriError::InvalidHandleResult(ref m) if m.contains("assemble=2")));
        assert_eq!(*ssri.calls.lock().unwrap(), 1);
    }
}
