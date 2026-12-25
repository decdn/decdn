use super::*;
use alloy::primitives::{U256, address, b256};

fn sample(pool_id_byte: u8, signer_byte: u8) -> LaneState {
    let mut pool = [0u8; 32];
    pool[31] = pool_id_byte;
    let mut signer = [0u8; 20];
    signer[19] = signer_byte;
    LaneState::hydrate(
        pool.into(),
        signer.into(),
        address!("00000000000000000000000000000000000000b2"),
        U256::from(10_000_000u64),
        1_900_000_000,
        U256::from(1_234u64),
        U256::from(4_096u64),
        Some([0xABu8; 65]),
        crate::lane::LaneChain::NONE,
    )
}

#[test]
fn only_a_failure_of_the_storage_is_a_storage_fault() {
    for (err, fault) in [
        (StoreError::Io(std::io::ErrorKind::StorageFull.into()), true),
        (StoreError::Backend("commit".into()), true),
        (StoreError::Codec("encode".into()), false),
        (
            StoreError::Corrupt {
                pool_id: None,
                detail: "row".into(),
            },
            false,
        ),
        (StoreError::Absent { path: "x".into() }, false),
    ] {
        assert_eq!(err.is_storage_fault(), fault, "{err}");
    }
}

#[test]
fn record_does_not_regress_the_registered_terms() -> Result<(), StoreError> {
    let store = MemoryPoolStateStore::new();
    let mut st = sample(1, 2);
    st.registered_until = 0;
    store.record(&st)?; // voucher-path shape: unknown
    store.set_registered(st.key(), 5_000, 1_800_000_000)?; // redeemer learns the terms
    // A later voucher record carries no registered terms again.
    store.record(&st)?;
    let got = store.get(st.key())?.ok_or(StoreError::Corrupt {
        pool_id: None,
        detail: "missing".into(),
    })?;
    assert_eq!(
        (got.registered_cap, got.registered_until),
        (5_000, 1_800_000_000),
        "record must not clobber to 0"
    );
    Ok(())
}

#[test]
fn set_registered_is_monotone_in_each_field() -> Result<(), StoreError> {
    let store = MemoryPoolStateStore::new();
    let st = sample(3, 4);
    store.record(&st)?;
    store.set_registered(st.key(), 7, 100)?;
    store.set_registered(st.key(), 9, 50)?; // the lower expiry is a no-op
    store.set_registered(st.key(), 8, 0)?; // the lower cap too
    let got = store.get(st.key())?.ok_or(StoreError::Corrupt {
        pool_id: None,
        detail: "x".into(),
    })?;
    assert_eq!((got.registered_cap, got.registered_until), (9, 100));
    Ok(())
}

#[test]
fn memory_store_round_trip() -> anyhow::Result<()> {
    let store = MemoryPoolStateStore::new();
    let a = sample(1, 1);
    let b = sample(2, 2);
    store.record(&a)?;
    store.record(&b)?;
    let mut all = store.load_all()?;
    all.sort_by_key(|s| s.pool_id);
    anyhow::ensure!(all.len() == 2);
    let first = all.first().ok_or_else(|| anyhow::anyhow!("missing [0]"))?;
    let second = all.get(1).ok_or_else(|| anyhow::anyhow!("missing [1]"))?;
    anyhow::ensure!(*first == a);
    anyhow::ensure!(*second == b);
    Ok(())
}

#[test]
fn memory_store_record_overwrites() -> anyhow::Result<()> {
    let store = MemoryPoolStateStore::new();
    let s = sample(1, 1);
    store.record(&s)?;
    // Re-record the same lane with an advanced amount (overwrite). The
    // `last_*` fields are private, so rebuild via `hydrate` rather than
    // mutating in place.
    let advanced = LaneState::hydrate(
        s.pool_id,
        s.signer,
        s.provider,
        s.cap,
        s.expiry,
        U256::from(9_999u64),
        s.last_bytes_delivered(),
        s.last_signature().copied(),
        crate::lane::LaneChain::NONE,
    );
    store.record(&advanced)?;
    let all = store.load_all()?;
    anyhow::ensure!(all.len() == 1);
    let only = all.first().ok_or_else(|| anyhow::anyhow!("missing [0]"))?;
    anyhow::ensure!(only.last_amount() == U256::from(9_999u64));
    Ok(())
}

#[test]
fn memory_store_forget_removes_entry() -> anyhow::Result<()> {
    let store = MemoryPoolStateStore::new();
    let s = sample(1, 1);
    let key = s.key();
    store.record(&s)?;
    store.forget(key)?;
    anyhow::ensure!(store.is_empty());
    // Forgetting a never-recorded lane is a no-op.
    store.forget(LaneKey {
        pool_id: b256!("1111111111111111111111111111111111111111111111111111111111111111"),
        signer: address!("00000000000000000000000000000000000000a1"),
        provider: address!("00000000000000000000000000000000000000b2"),
    })?;
    Ok(())
}

mod settlement_ledger {
    use super::*;

    const POOL_A: Deployment = Deployment {
        chain_id: 421_614,
        payment_pool: alloy::primitives::Address::repeat_byte(0xA1),
    };
    const POOL_B: Deployment = Deployment {
        chain_id: 84_532,
        payment_pool: alloy::primitives::Address::repeat_byte(0xB2),
    };

    fn row(block: u64, log_index: u64, tx_byte: u8) -> SettlementRecord {
        row_on(POOL_A, block, log_index, tx_byte)
    }

    fn row_on(deployment: Deployment, block: u64, log_index: u64, tx_byte: u8) -> SettlementRecord {
        SettlementRecord {
            deployment,
            block_number: block,
            log_index,
            tx_hash: B256::repeat_byte(tx_byte),
            landed_at_unix: 1_700_000_000 + block,
            gross_micro_usdc: 1_000,
            net_micro_usdc: 600,
            bytes_delivered: 2_048,
            operator: alloy::primitives::Address::repeat_byte(0x0E),
        }
    }

    #[test]
    fn memory_ledger_loads_in_chain_order() -> Result<(), StoreError> {
        let ledger = MemorySettlementLedger::default();
        ledger.record_settlement(&row(20, 1, 0xC))?;
        ledger.record_settlement(&row(10, 5, 0xA))?;
        ledger.record_settlement(&row(20, 0, 0xB))?;
        let keys: Vec<_> = ledger
            .load_settlements()?
            .iter()
            .map(SettlementRecord::key)
            .collect();
        assert_eq!(
            keys,
            vec![(POOL_A, 10, 5), (POOL_A, 20, 0), (POOL_A, 20, 1)]
        );
        Ok(())
    }

    /// Block numbers are per chain: the same `(block, log_index)` on two
    /// deployments is two rows.
    #[test]
    fn memory_ledger_keeps_deployments_apart() -> Result<(), StoreError> {
        let ledger = MemorySettlementLedger::default();
        ledger.record_settlement(&row_on(POOL_A, 10, 0, 0xA))?;
        ledger.record_settlement(&row_on(POOL_B, 10, 0, 0xB))?;
        assert_eq!(ledger.load_settlements()?.len(), 2);
        assert!(ledger.has_settlement_tx(POOL_B, 10, B256::repeat_byte(0xB))?);
        assert!(!ledger.has_settlement_tx(POOL_A, 10, B256::repeat_byte(0xB))?);
        Ok(())
    }

    #[test]
    fn memory_ledger_overwrites_the_same_key() -> Result<(), StoreError> {
        let ledger = MemorySettlementLedger::default();
        ledger.record_settlement(&row(10, 0, 0xA))?;
        let mut again = row(10, 0, 0xA);
        again.net_micro_usdc = 601;
        ledger.record_settlement(&again)?;
        let rows = ledger.load_settlements()?;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows.first().map(|r| r.net_micro_usdc), Some(601));
        Ok(())
    }

    #[test]
    fn memory_ledger_knows_its_tx_hashes() -> Result<(), StoreError> {
        let ledger = MemorySettlementLedger::default();
        assert!(!ledger.has_settlement_tx(POOL_A, 10, B256::repeat_byte(0xA))?);
        ledger.record_settlement(&row(10, 0, 0xA))?;
        assert!(ledger.has_settlement_tx(POOL_A, 10, B256::repeat_byte(0xA))?);
        assert!(!ledger.has_settlement_tx(POOL_A, 10, B256::repeat_byte(0xB))?);
        assert!(
            !ledger.has_settlement_tx(POOL_A, 11, B256::repeat_byte(0xA))?,
            "the guard reads the named block only"
        );
        Ok(())
    }
}
