//! Focused unit coverage for the engine sequencer round helpers.

#[cfg(test)]
mod tests {
    use crate::ssri::{handle_intentions, validate_batch_plan, SsriError, SsriHost};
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
            Ok(ctx)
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
        assert!(matches!(
            validate_batch_plan(&BatchPlan {
                max_intentions: 0,
                order: Order::Asc,
                handle_size: 1,
            }),
            Err(SsriError::Unusable(_))
        ));
        assert!(matches!(
            validate_batch_plan(&BatchPlan {
                max_intentions: 4,
                order: Order::Desc,
                handle_size: 0,
            }),
            Err(SsriError::Unusable(_))
        ));
        assert!(matches!(
            validate_batch_plan(&BatchPlan {
                max_intentions: 2,
                order: Order::Asc,
                handle_size: 3,
            }),
            Err(SsriError::Unusable(_))
        ));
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
        let ctx = handle_intentions(&ssri, &[], vec![0x01], &items, 2).unwrap();
        assert_eq!(*ssri.handles.lock().unwrap(), 3);
        assert_eq!(*ssri.chunks.lock().unwrap(), vec![2, 2, 1]);
        assert_eq!(ctx, vec![0x01, 2, 2, 1]);
    }
}
