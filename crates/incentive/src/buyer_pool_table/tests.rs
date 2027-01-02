use alloy::primitives::{address, b256};
use tempfile::TempDir;

use super::*;

/// A bare `redb` database in a temp dir. These tests drive the shared
/// table ops directly, so they need no store, no data-dir hardening,
/// and no file layout — which is the point: the ops are agnostic about
/// who owns the file.
fn db() -> anyhow::Result<(TempDir, Database)> {
    let dir = tempfile::tempdir()?;
    let db = Database::create(dir.path().join("t.redb"))?;
    Ok((dir, db))
}

/// The deployment every fixture row lives on, unless a test names another.
const DEPLOYMENT: Deployment = Deployment {
    chain_id: 421_614,
    payment_pool: Address::repeat_byte(0x9c),
};

fn tbl(db: &Database) -> BuyerPoolTable<'_> {
    BuyerPoolTable::new(db)
}

/// `true` if the buyer table was never created. Distinguishes "no row"
/// from "no table" so the no-row ops can be held to not creating one.
fn table_absent(db: &Database) -> anyhow::Result<bool> {
    let read_txn = db.begin_read()?;
    Ok(matches!(
        read_txn.open_table(BUYER_POOL_TABLE),
        Err(redb::TableError::TableDoesNotExist(_))
    ))
}

/// Every `byte` gets a **distinct** `pool_id` too (derived from the same
/// byte): `pool_id` is the store's primary key, so two fixtures sharing
/// one `pool_id` would collide in the primary table instead of
/// coexisting as two independent pools. One lane, keyed off `owner` as
/// both signer and provider seed byte, tracks the sample's cumulative
/// progress.
fn state(byte: u8) -> BuyerPoolState {
    let mut id = [0u8; 32];
    id[31] = byte;
    let mut own = [0u8; 20];
    own[19] = byte;
    let owner = Address::from(own);
    let pool_id = PoolId::from(id);
    let mut s = BuyerPoolState::new(
        pool_id,
        DEPLOYMENT,
        owner,
        address!("a0b86991c6218b36c1d19d4a2e9eb0ce3606eb48"),
        U256::from(10_000_000u64),
    );
    let lane = LaneKey {
        pool_id,
        signer: owner,
        provider: address!("00000000000000000000000000000000000000b2"),
    };
    let _ = s.advance_lane(
        lane,
        U256::from(byte) * U256::from(1_024u64),
        U256::from(byte) * U256::from(1_000u64),
    );
    s
}

/// Mirrors `state(1)`, named for the round-trip test below.
fn sample_state() -> BuyerPoolState {
    state(1)
}

const OTHER_POOL: PoolId =
    b256!("ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff");

/// Golden fixture: two distinct lanes with distinct byte patterns in
/// every field. Postcard writes fields (and vec elements) positionally,
/// so a golden can only catch a reordering if the swapped fields encode
/// differently — every field here holds a unique byte pattern.
fn golden_state() -> anyhow::Result<BuyerPoolState> {
    let pool_id = B256::repeat_byte(0x11);
    let owner = Address::repeat_byte(0x22);
    let lane_a = LaneKey {
        pool_id,
        signer: Address::repeat_byte(0x66),
        provider: Address::repeat_byte(0x77),
    };
    let lane_b = LaneKey {
        pool_id,
        signer: Address::repeat_byte(0x88),
        provider: Address::repeat_byte(0x99),
    };
    let mut s = BuyerPoolState::adopt(
        pool_id,
        Deployment {
            chain_id: 0x5555_5555_5555_5555,
            payment_pool: Address::repeat_byte(0x9c),
        },
        owner,
        Address::repeat_byte(0x33),
        U256::from(0xAAAA_AAAA_AAAA_AAAAu64),
        U256::from(0xF0F0_F0F0_F0F0_F0F0u64),
    );
    s.advance_lane(
        lane_a,
        U256::from(0xDDDD_DDDD_DDDD_DDDDu64),
        U256::from(0xBBBB_BBBB_BBBB_BBBBu64),
    )?;
    s.advance_lane(
        lane_b,
        U256::from(0xEEEE_EEEE_EEEE_EEEEu64),
        U256::from(0xCCCC_CCCC_CCCC_CCCCu64),
    )?;
    Ok(s)
}

use alloy::primitives::B256;

/// Postcard encoding of [`golden_state`] (schema 1). Two lanes, sorted
/// by `(signer, provider)` for a deterministic encoding regardless of
/// `HashMap` iteration order.
///
/// The lane row is the two cumulatives and nothing else. A chain hangs off
/// the anchor in its own opening voucher (ADR 003 §One chain per lane), so
/// `last_amount` already says which chain the lane resumes on — there is no
/// counter here to keep, and none to get wrong.
const GOLDEN_RECORD_HEX: &str = concat!(
    "01",                                                               // schema_version (varint)
    "1111111111111111111111111111111111111111111111111111111111111111", // pool_id
    "5555555555555555",                                                 // chain_id (big-endian)
    "9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c",                         // payment_pool
    "2222222222222222222222222222222222222222",                         // owner
    "3333333333333333333333333333333333333333",                         // token
    "000000000000000000000000000000000000000000000000aaaaaaaaaaaaaaaa", // deposit
    "02",                                       // lanes: length prefix (2 entries)
    "6666666666666666666666666666666666666666", // lane a: signer
    "7777777777777777777777777777777777777777", // lane a: provider
    "000000000000000000000000000000000000000000000000bbbbbbbbbbbbbbbb", // lane a: last_amount
    "000000000000000000000000000000000000000000000000dddddddddddddddd", // lane a: last_bytes
    "8888888888888888888888888888888888888888", // lane b: signer
    "9999999999999999999999999999999999999999", // lane b: provider
    "000000000000000000000000000000000000000000000000cccccccccccccccc", // lane b: last_amount
    "000000000000000000000000000000000000000000000000eeeeeeeeeeeeeeee", // lane b: last_bytes
    "000000000000000000000000000000000000000000000000f0f0f0f0f0f0f0f0", // redeemed_elsewhere
);

/// Lowercase hex of `bytes`. `fold` + `write!` rather than the obvious
/// `map(format!).collect()`, which trips `clippy::format_collect`.
fn hex_of(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    bytes
        .iter()
        .fold(String::with_capacity(bytes.len() * 2), |mut acc, b| {
            // Infallible: writing to a String never errors.
            let _ = write!(acc, "{b:02x}");
            acc
        })
}

/// The buyer record is a **frozen on-disk format**, shared by the
/// node's `buyer.redb` and the client's `buyer-pools.redb`. Postcard
/// encodes struct fields positionally and unnamed, so reordering,
/// retyping, or inserting a field rewrites the bytes with no compile
/// error and no other test failure — every store the suites build is a
/// fresh tempdir, so they would all still pass while the bytes on disk
/// silently changed meaning.
///
/// This golden is the tripwire for that, and the only test here that
/// would fail on such a change.
#[test]
fn encode_is_byte_stable() -> anyhow::Result<()> {
    let hex = hex_of(&encode_record(&golden_state()?)?);
    anyhow::ensure!(
        hex == GOLDEN_RECORD_HEX,
        "the buyer record's on-disk encoding changed — this orphans every existing record in \
         both `buyer.redb` and `buyer-pools.redb`.\n  got:  {hex}\n  want: {GOLDEN_RECORD_HEX}",
    );
    Ok(())
}

/// The frozen bytes must also *decode* back to the fixture — the
/// direction that actually matters (a record already on disk still
/// loads).
#[test]
fn golden_bytes_still_decode() -> anyhow::Result<()> {
    let bytes: Vec<u8> = (0..GOLDEN_RECORD_HEX.len() / 2)
        .map(|i| {
            GOLDEN_RECORD_HEX
                .get(i * 2..i * 2 + 2)
                .ok_or_else(|| anyhow::anyhow!("odd-length golden hex"))
                .and_then(|b| u8::from_str_radix(b, 16).map_err(Into::into))
        })
        .collect::<anyhow::Result<_>>()?;
    let want = golden_state()?;
    let got = decode_record(&pool_key(want.deployment, want.pool_id), &bytes)?;
    anyhow::ensure!(
        got == want,
        "frozen bytes no longer decode:\n {got:?}\n {want:?}"
    );
    Ok(())
}

#[test]
fn open_empty_store_returns_no_entries() -> anyhow::Result<()> {
    let (_d, db) = db()?;
    anyhow::ensure!(tbl(&db).load_all()?.pools.is_empty());
    anyhow::ensure!(tbl(&db).get_by_owner(DEPLOYMENT, state(1).owner)?.is_none());
    anyhow::ensure!(
        tbl(&db)
            .get_by_pool_id(DEPLOYMENT, state(1).pool_id)?
            .is_none()
    );
    Ok(())
}

/// The part of a lane's amount that its payer did not pay itself leaves the
/// adopted row's redeemed spend once. A repeated write moves nothing, and a
/// later takeover moves only what it adds over the recorded amount.
#[test]
fn a_taken_over_amount_leaves_the_redeemed_spend_once() -> anyhow::Result<()> {
    let (_d, db) = db()?;
    let base = state(1);
    let s = BuyerPoolState::hydrate(
        base.pool_id,
        base.deployment,
        base.owner,
        base.token,
        base.deposit,
        base.lanes().collect(),
        U256::from(100u64),
    );
    tbl(&db).record(&s)?;
    let lane = LaneKey {
        pool_id: s.pool_id,
        signer: Address::repeat_byte(0x61),
        provider: Address::repeat_byte(0x71),
    };
    let tracked = s.committed_amount();
    // (amount, held, redeemed elsewhere after the write)
    for (amount, held, elsewhere) in [
        (70u64, 60u64, 40u64), // resumes at 60 and pays 10
        (70, 60, 40),          // the same write again
        (80, 60, 40),          // pays 10 more
        (95, 90, 30),          // resumes at 90, 10 above the record
    ] {
        let outcome = tbl(&db).advance_progress(
            DEPLOYMENT,
            s.owner,
            s.pool_id,
            lane,
            BuyerLaneProgress {
                last_bytes: U256::from(amount * 1000),
                last_amount: U256::from(amount),
            },
            U256::from(held),
        )?;
        anyhow::ensure!(matches!(outcome, AdvanceOutcome::Advanced));
        let row = tbl(&db)
            .get_by_pool_id(DEPLOYMENT, s.pool_id)?
            .ok_or_else(|| anyhow::anyhow!("row"))?;
        anyhow::ensure!(
            row.redeemed_elsewhere() == U256::from(elsewhere),
            "{amount} of which {held}: {}",
            row.redeemed_elsewhere()
        );
        anyhow::ensure!(row.pool_spend() == tracked + U256::from(amount + elsewhere));
    }
    Ok(())
}

#[test]
fn record_round_trips_and_keys_by_pool_id() -> anyhow::Result<()> {
    let (_d, db) = db()?;
    let s = sample_state();
    tbl(&db).record(&s)?;

    let by_id = tbl(&db)
        .get_by_pool_id(DEPLOYMENT, s.pool_id)?
        .ok_or_else(|| anyhow::anyhow!("missing by pool_id"))?;
    anyhow::ensure!(by_id == s);

    let by_owner = tbl(&db)
        .get_by_owner(DEPLOYMENT, s.owner)?
        .ok_or_else(|| anyhow::anyhow!("missing by owner"))?;
    anyhow::ensure!(by_owner.pool_id == s.pool_id);
    anyhow::ensure!(by_owner == s);
    Ok(())
}

#[test]
fn record_get_and_persist_across_reopen() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("t.redb");
    let a = state(1);
    let b = state(2);
    {
        let db = Database::create(&path)?;
        tbl(&db).record(&a)?;
        tbl(&db).record(&b)?;
        let got = tbl(&db)
            .get_by_owner(DEPLOYMENT, a.owner)?
            .ok_or_else(|| anyhow::anyhow!("missing a"))?;
        anyhow::ensure!(got == a, "get_by_owner must round-trip");
    }
    // Reopen the same file: records survive.
    let db = Database::create(&path)?;
    let mut load = tbl(&db).load_all()?;
    load.pools.sort_by_key(|s| s.owner);
    anyhow::ensure!(load.pools.len() == 2);
    anyhow::ensure!(*load.pools.first().ok_or_else(|| anyhow::anyhow!("[0]"))? == a);
    anyhow::ensure!(*load.pools.get(1).ok_or_else(|| anyhow::anyhow!("[1]"))? == b);
    Ok(())
}

#[test]
fn record_overwrites_by_owner() -> anyhow::Result<()> {
    let (_d, db) = db()?;
    let mut s = state(5);
    tbl(&db).record(&s)?;
    s.deposit = U256::from(20_000_000u64);
    tbl(&db).record(&s)?;
    anyhow::ensure!(
        tbl(&db).load_all()?.pools.len() == 1,
        "same owner overwrites"
    );
    let only = tbl(&db)
        .get_by_owner(DEPLOYMENT, s.owner)?
        .ok_or_else(|| anyhow::anyhow!("missing"))?;
    anyhow::ensure!(only.deposit == U256::from(20_000_000u64));
    Ok(())
}

#[test]
fn load_all_returns_every_recorded_pool() -> anyhow::Result<()> {
    let (_d, db) = db()?;
    for byte in 1..=4u8 {
        tbl(&db).record(&state(byte))?;
    }
    let mut got: Vec<_> = tbl(&db).load_all()?.pools.iter().map(|s| s.owner).collect();
    got.sort_unstable();
    let want: Vec<_> = (1..=4u8).map(|b| state(b).owner).collect();
    anyhow::ensure!(got == want, "load_all must return every owner, got {got:?}");
    Ok(())
}

#[test]
fn forget_removes_entry_and_is_noop_when_absent() -> anyhow::Result<()> {
    let (_d, db) = db()?;
    let s = state(3);
    tbl(&db).record(&s)?;
    tbl(&db).forget(DEPLOYMENT, s.owner)?;
    anyhow::ensure!(tbl(&db).load_all()?.pools.is_empty());
    // forget on an unknown owner is a no-op.
    tbl(&db).forget(
        DEPLOYMENT,
        address!("00000000000000000000000000000000000000ff"),
    )?;
    Ok(())
}

/// An OLDER record is rejected, not decoded.
///
/// This is why the version is matched exactly rather than as a ceiling. The
/// fields are positional, so a record in a different layout — one without
/// `chain_id`, say — would decode the first 8 bytes of its `payment_pool`
/// into `chain_id`, and every field after it would shift, with no error. A
/// silently wrong deployment tag is the one outcome the tag exists to
/// prevent, so the reader refuses it instead.
#[test]
fn older_schema_version_is_rejected_not_misdecoded() -> anyhow::Result<()> {
    let (_d, db) = db()?;
    let s = state(1);
    let mut stored = StoredBuyerPoolState::from(&s);
    stored.schema_version = 0;
    let encoded = postcard::to_allocvec(&stored)?;
    tbl(&db).insert_raw(DEPLOYMENT, s.pool_id, &encoded)?;

    let load = tbl(&db).load_all()?;
    anyhow::ensure!(
        load.pools.is_empty(),
        "an older-schema record must be skipped by load_all, never hydrated",
    );
    anyhow::ensure!(load.skipped == vec![s.pool_id]);
    let err = tbl(&db)
        .get_by_pool_id(DEPLOYMENT, s.pool_id)
        .err()
        .ok_or_else(|| anyhow::anyhow!("an older schema must reject on get_by_pool_id"))?;
    anyhow::ensure!(
        matches!(
            err,
            StoreError::UnsupportedSchema { found, supported }
                if found == 0 && supported == BUYER_SUPPORTED_SCHEMA_VERSION
        ),
        "expected UnsupportedSchema for the older record, got {err:?}"
    );
    Ok(())
}

/// A buyer record stamped with a future schema version must NOT fail
/// hydration — that would disable the whole buyer path and the reclaim
/// sweep. `load_all` skips it; the point lookup still surfaces the precise
/// error.
#[test]
fn future_schema_version_skipped_on_hydration() -> anyhow::Result<()> {
    let (_d, db) = db()?;
    let s = state(1);
    let mut stored = StoredBuyerPoolState::from(&s);
    stored.schema_version = BUYER_SUPPORTED_SCHEMA_VERSION + 1;
    let encoded = postcard::to_allocvec(&stored)?;
    tbl(&db).insert_raw(DEPLOYMENT, s.pool_id, &encoded)?;

    let load = tbl(&db).load_all()?;
    anyhow::ensure!(
        load.pools.is_empty(),
        "future-schema record must be skipped, not propagated, by load_all",
    );
    anyhow::ensure!(load.skipped == vec![s.pool_id]);
    let err = tbl(&db)
        .get_by_pool_id(DEPLOYMENT, s.pool_id)
        .err()
        .ok_or_else(|| anyhow::anyhow!("future schema must reject on get_by_pool_id"))?;
    anyhow::ensure!(
        matches!(
            err,
            StoreError::UnsupportedSchema { found, supported }
                if found == BUYER_SUPPORTED_SCHEMA_VERSION + 1
                    && supported == BUYER_SUPPORTED_SCHEMA_VERSION,
        ),
        "expected UnsupportedSchema, got {err:?}",
    );
    Ok(())
}

/// Garbage value bytes under a real buyer key are skipped by `load_all`
/// (one bad row must not strand every other pool's deposit — PR #753
/// review), while a healthy record alongside it survives.
#[test]
fn corrupt_value_bytes_skipped_keeps_healthy() -> anyhow::Result<()> {
    let (_d, db) = db()?;
    let healthy = state(2);
    tbl(&db).record(&healthy)?;
    tbl(&db).insert_raw(DEPLOYMENT, state(3).pool_id, &[0u8; 8])?; // far too short

    let load = tbl(&db).load_all()?;
    anyhow::ensure!(
        load.pools.len() == 1 && load.pools.first() == Some(&healthy),
        "corrupt row must be skipped while the healthy row survives, got {load:?}",
    );
    anyhow::ensure!(
        load.skipped == vec![state(3).pool_id],
        "the skipped pool_id is the only repair handle, got {load:?}",
    );
    let err = tbl(&db)
        .get_by_pool_id(DEPLOYMENT, state(3).pool_id)
        .err()
        .ok_or_else(|| anyhow::anyhow!("garbage value must reject on get_by_pool_id"))?;
    anyhow::ensure!(
        matches!(&err, StoreError::Corrupt { detail, .. } if detail.contains("postcard decode")),
        "expected Corrupt(postcard decode), got {err:?}",
    );
    Ok(())
}

/// A record whose embedded `pool_id` doesn't match its table key is
/// skipped by `load_all`; the point lookup still surfaces `Corrupt`.
#[test]
fn pool_id_key_mismatch_skipped_on_hydration() -> anyhow::Result<()> {
    let (_d, db) = db()?;
    let s_for_a = state(0xAA);
    let encoded = postcard::to_allocvec(&StoredBuyerPoolState::from(&s_for_a))?;
    // Filed under a *different* pool_id's key.
    tbl(&db).insert_raw(DEPLOYMENT, state(0xBB).pool_id, &encoded)?;

    let load = tbl(&db).load_all()?;
    anyhow::ensure!(
        load.pools.is_empty(),
        "pool_id/key-mismatch record must be skipped by load_all",
    );
    anyhow::ensure!(load.skipped == vec![state(0xBB).pool_id]);
    let err = tbl(&db)
        .get_by_pool_id(DEPLOYMENT, state(0xBB).pool_id)
        .err()
        .ok_or_else(|| anyhow::anyhow!("pool_id/key mismatch must reject on get_by_pool_id"))?;
    anyhow::ensure!(
        matches!(&err, StoreError::Corrupt { detail, .. } if detail.contains("does not match table key")),
        "expected Corrupt(does not match table key), got {err:?}",
    );
    Ok(())
}

/// Forward-compat: a future writer's additive trailing bytes after the
/// buyer prefix decode cleanly (`take_from_bytes`).
#[test]
fn extra_trailing_bytes_are_tolerated() -> anyhow::Result<()> {
    let (_d, db) = db()?;
    let s = state(0x42);
    let mut encoded = postcard::to_allocvec(&StoredBuyerPoolState::from(&s))?;
    encoded.extend_from_slice(&[0xDE, 0xAD, 0xBE, 0xEF, 0x00, 0x01]);
    tbl(&db).insert_raw(DEPLOYMENT, s.pool_id, &encoded)?;

    let load = tbl(&db).load_all()?;
    anyhow::ensure!(load.pools.len() == 1);
    let only = load
        .pools
        .first()
        .ok_or_else(|| anyhow::anyhow!("missing"))?;
    anyhow::ensure!(*only == s, "prefix must decode despite trailing bytes");
    Ok(())
}

/// `forget_if_pool` (compare-and-delete) deletes only the matching
/// pool — the lost-update guard for the reclaim sweep.
#[test]
fn forget_if_pool_is_compare_and_delete() -> anyhow::Result<()> {
    let (_d, db) = db()?;
    // CAS on a never-written store is a no-op (false).
    anyhow::ensure!(!tbl(&db).forget_if_pool(DEPLOYMENT, state(1).owner, state(1).pool_id)?);

    let s = state(4);
    tbl(&db).record(&s)?;
    // Wrong pool id → not deleted, row survives.
    anyhow::ensure!(
        !tbl(&db).forget_if_pool(DEPLOYMENT, s.owner, OTHER_POOL)?,
        "mismatched pool must not delete"
    );
    anyhow::ensure!(
        tbl(&db).get_by_owner(DEPLOYMENT, s.owner)?.is_some(),
        "row must survive"
    );
    // Matching pool id → deleted.
    anyhow::ensure!(tbl(&db).forget_if_pool(DEPLOYMENT, s.owner, s.pool_id)?);
    anyhow::ensure!(tbl(&db).get_by_owner(DEPLOYMENT, s.owner)?.is_none());
    Ok(())
}

/// #838: a stale `advance_progress` reporting an amount below the
/// committed watermark is rejected and leaves the committed watermark
/// intact.
#[test]
fn advance_progress_cannot_regress_committed_watermark() -> anyhow::Result<()> {
    let (_d, db) = db()?;
    let s = state(8);
    tbl(&db).record(&s)?;
    let lane = s
        .lanes()
        .next()
        .map(|(k, _)| k)
        .ok_or_else(|| anyhow::anyhow!("fixture has no lane"))?;
    let progress = s
        .lane_progress(lane)
        .ok_or_else(|| anyhow::anyhow!("missing progress"))?;

    let outcome = tbl(&db).advance_progress(
        DEPLOYMENT,
        s.owner,
        s.pool_id,
        lane,
        BuyerLaneProgress {
            last_bytes: progress.last_bytes,
            last_amount: progress.last_amount - U256::from(1u64),
        },
        U256::ZERO,
    )?;
    anyhow::ensure!(
        matches!(outcome, AdvanceOutcome::Regressed(_)),
        "stale progress must be rejected, got {outcome:?}"
    );
    let stored = tbl(&db)
        .get_by_owner(DEPLOYMENT, s.owner)?
        .ok_or_else(|| anyhow::anyhow!("row vanished"))?;
    anyhow::ensure!(
        stored.lane_progress(lane) == Some(progress),
        "committed watermark regressed"
    );
    Ok(())
}

/// #838: the atomic mutators are pool-id guarded (a row replaced by a
/// newer open for the same owner is not clobbered) and report unknown
/// owners.
#[test]
fn advance_and_deposit_guard_on_pool_and_owner() -> anyhow::Result<()> {
    let (_d, db) = db()?;
    let ghost = state(1);
    let ghost_lane = ghost
        .lanes()
        .next()
        .map(|(k, _)| k)
        .ok_or_else(|| anyhow::anyhow!("fixture has no lane"))?;
    anyhow::ensure!(
        tbl(&db).advance_progress(
            DEPLOYMENT,
            ghost.owner,
            ghost.pool_id,
            ghost_lane,
            BuyerLaneProgress {
                last_bytes: U256::from(1u64),
                last_amount: U256::from(1u64)
            },
            U256::ZERO
        )? == AdvanceOutcome::UnknownPool
    );
    anyhow::ensure!(
        tbl(&db).add_deposit(DEPLOYMENT, ghost.owner, ghost.pool_id, U256::from(1u64))?
            == DepositOutcome::UnknownPool
    );

    let s = state(9);
    tbl(&db).record(&s)?;
    let lane = s
        .lanes()
        .next()
        .map(|(k, _)| k)
        .ok_or_else(|| anyhow::anyhow!("fixture has no lane"))?;

    // With the table now present, an unrecorded owner must still report
    // UnknownPool. Both these calls and the never-written-store calls
    // above return from inside the write transaction.
    let absent = state(0x5A);
    let absent_lane = absent
        .lanes()
        .next()
        .map(|(k, _)| k)
        .ok_or_else(|| anyhow::anyhow!("fixture has no lane"))?;
    anyhow::ensure!(
        tbl(&db).advance_progress(
            DEPLOYMENT,
            absent.owner,
            absent.pool_id,
            absent_lane,
            BuyerLaneProgress {
                last_bytes: U256::from(1u64),
                last_amount: U256::from(1u64)
            },
            U256::ZERO
        )? == AdvanceOutcome::UnknownPool,
        "advance_progress on an absent row of an existing table"
    );
    anyhow::ensure!(
        tbl(&db).add_deposit(DEPLOYMENT, absent.owner, absent.pool_id, U256::from(1u64))?
            == DepositOutcome::UnknownPool,
        "add_deposit on an absent row of an existing table"
    );

    anyhow::ensure!(
        tbl(&db).advance_progress(
            DEPLOYMENT,
            s.owner,
            OTHER_POOL,
            lane,
            BuyerLaneProgress {
                last_bytes: U256::from(99u64),
                last_amount: U256::from(99u64)
            },
            U256::ZERO
        )? == AdvanceOutcome::PoolMismatch
    );
    anyhow::ensure!(
        tbl(&db).add_deposit(DEPLOYMENT, s.owner, OTHER_POOL, U256::from(1u64))?
            == DepositOutcome::PoolMismatch
    );
    let stored = tbl(&db)
        .get_by_owner(DEPLOYMENT, s.owner)?
        .ok_or_else(|| anyhow::anyhow!("row vanished"))?;
    anyhow::ensure!(stored == s, "mismatched calls must not mutate the row");
    Ok(())
}

/// The no-row operations must not implicitly create the table on a
/// never-written store. Each opens it inside a write transaction, then
/// returns without committing; abort-on-drop must roll the creation
/// back. Committing any of these no-write paths leaves the table behind
/// and makes the corresponding assertion fail.
#[test]
fn no_row_ops_do_not_create_the_table() -> anyhow::Result<()> {
    let (_d, db) = db()?;
    let s = state(1);
    let lane = s
        .lanes()
        .next()
        .map(|(k, _)| k)
        .ok_or_else(|| anyhow::anyhow!("fixture has no lane"))?;

    tbl(&db).forget(DEPLOYMENT, s.owner)?;
    anyhow::ensure!(table_absent(&db)?, "forget created the table");

    anyhow::ensure!(!tbl(&db).forget_if_pool(DEPLOYMENT, s.owner, s.pool_id)?);
    anyhow::ensure!(table_absent(&db)?, "forget_if_pool created the table");

    anyhow::ensure!(
        tbl(&db).advance_progress(
            DEPLOYMENT,
            s.owner,
            s.pool_id,
            lane,
            BuyerLaneProgress {
                last_bytes: U256::from(1u64),
                last_amount: U256::from(1u64)
            },
            U256::ZERO
        )? == AdvanceOutcome::UnknownPool
    );
    anyhow::ensure!(table_absent(&db)?, "advance_progress created the table");

    anyhow::ensure!(
        tbl(&db).add_deposit(DEPLOYMENT, s.owner, s.pool_id, U256::from(1u64))?
            == DepositOutcome::UnknownPool
    );
    anyhow::ensure!(table_absent(&db)?, "add_deposit created the table");

    // `record`, by contrast, is supposed to create it.
    tbl(&db).record(&s)?;
    anyhow::ensure!(!table_absent(&db)?, "record must create the table");
    Ok(())
}

/// Real deletions still honour the `Durability::Immediate` contract:
/// both unconditional and compare-and-delete removals survive a
/// database reopen.
#[test]
fn forget_deletions_survive_reopen() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("t.redb");
    let forgotten = state(0x31);
    let compare_deleted = state(0x32);
    let retained = state(0x33);
    {
        let db = Database::create(&path)?;
        tbl(&db).record(&forgotten)?;
        tbl(&db).record(&compare_deleted)?;
        tbl(&db).record(&retained)?;

        tbl(&db).forget(DEPLOYMENT, forgotten.owner)?;
        anyhow::ensure!(tbl(&db).forget_if_pool(
            DEPLOYMENT,
            compare_deleted.owner,
            compare_deleted.pool_id
        )?);
    }

    let db = Database::create(&path)?;
    anyhow::ensure!(
        tbl(&db)
            .get_by_owner(DEPLOYMENT, forgotten.owner)?
            .is_none()
    );
    anyhow::ensure!(
        tbl(&db)
            .get_by_owner(DEPLOYMENT, compare_deleted.owner)?
            .is_none()
    );
    anyhow::ensure!(
        tbl(&db).get_by_owner(DEPLOYMENT, retained.owner)? == Some(retained),
        "unrelated row must survive both durable deletions"
    );
    Ok(())
}

/// #838: the atomic mutators honour the `Durability::Immediate` "MUST
/// commit durably" contract — an `advance_progress` + `add_deposit`
/// survive a close/reopen, while a no-write `PoolMismatch` persists
/// nothing.
#[test]
fn advance_and_deposit_survive_reopen() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("t.redb");
    let s = state(2);
    let lane = s
        .lanes()
        .next()
        .map(|(k, _)| k)
        .ok_or_else(|| anyhow::anyhow!("fixture has no lane"))?;
    let progress = s
        .lane_progress(lane)
        .ok_or_else(|| anyhow::anyhow!("missing progress"))?;
    {
        let db = Database::create(&path)?;
        tbl(&db).record(&s)?;
        anyhow::ensure!(
            tbl(&db).advance_progress(
                DEPLOYMENT,
                s.owner,
                s.pool_id,
                lane,
                BuyerLaneProgress {
                    last_bytes: progress.last_bytes + U256::from(3_000u64),
                    last_amount: progress.last_amount + U256::from(30u64)
                },
                U256::ZERO
            )? == AdvanceOutcome::Advanced
        );
        anyhow::ensure!(
            tbl(&db).add_deposit(DEPLOYMENT, s.owner, s.pool_id, U256::from(40u64))?
                == DepositOutcome::Added(s.deposit + U256::from(40u64))
        );
        // A mismatched (no-write) call must leave nothing extra to
        // persist.
        anyhow::ensure!(
            tbl(&db).add_deposit(DEPLOYMENT, s.owner, OTHER_POOL, U256::from(1u64))?
                == DepositOutcome::PoolMismatch
        );
    }
    let db = Database::create(&path)?;
    let reopened = tbl(&db)
        .get_by_owner(DEPLOYMENT, s.owner)?
        .ok_or_else(|| anyhow::anyhow!("row vanished across reopen"))?;
    let reopened_progress = reopened
        .lane_progress(lane)
        .ok_or_else(|| anyhow::anyhow!("lane vanished across reopen"))?;
    anyhow::ensure!(reopened_progress.last_bytes == progress.last_bytes + U256::from(3_000u64));
    anyhow::ensure!(reopened_progress.last_amount == progress.last_amount + U256::from(30u64));
    anyhow::ensure!(
        reopened.deposit == s.deposit + U256::from(40u64),
        "mismatched call must not have altered the deposit"
    );
    Ok(())
}

/// #838: interleaving `add_deposit` with `advance_progress` on the same
/// owner row must lose neither the deposit accrual nor the watermark
/// advance. The pre-fix `get → mutate → record` (read outside the write
/// txn) would clobber one writer with the other's stale snapshot; the
/// atomic in-txn mutators serialise correctly.
#[test]
fn concurrent_top_up_and_progress_preserve_both() -> anyhow::Result<()> {
    const N: u64 = 300;
    let (_d, db) = db()?;
    let db = std::sync::Arc::new(db);
    let mut base = BuyerPoolState::new(
        PoolId::repeat_byte(6),
        DEPLOYMENT,
        Address::repeat_byte(6),
        address!("a0b86991c6218b36c1d19d4a2e9eb0ce3606eb48"),
        U256::from(1_000u64),
    );
    let lane = LaneKey {
        pool_id: base.pool_id,
        signer: base.owner,
        provider: address!("00000000000000000000000000000000000000b6"),
    };
    base.advance_lane(lane, U256::ZERO, U256::ZERO)?;
    tbl(&db).record(&base)?;
    let (owner, pool_id) = (base.owner, base.pool_id);

    let depositor = std::sync::Arc::clone(&db);
    let deposit_thread = std::thread::spawn(move || -> anyhow::Result<()> {
        for _ in 0..N {
            let outcome =
                tbl(&depositor).add_deposit(DEPLOYMENT, owner, pool_id, U256::from(1u64))?;
            anyhow::ensure!(
                matches!(outcome, DepositOutcome::Added(_)),
                "deposit outcome {outcome:?}"
            );
        }
        Ok(())
    });
    let advancer = std::sync::Arc::clone(&db);
    let progress_thread = std::thread::spawn(move || -> anyhow::Result<()> {
        for i in 1..=N {
            let outcome = tbl(&advancer).advance_progress(
                DEPLOYMENT,
                owner,
                pool_id,
                lane,
                BuyerLaneProgress {
                    last_bytes: U256::from(i) * U256::from(1_024u64),
                    last_amount: U256::from(i) * U256::from(10u64),
                },
                U256::ZERO,
            )?;
            anyhow::ensure!(
                outcome == AdvanceOutcome::Advanced,
                "advance outcome {outcome:?}"
            );
        }
        Ok(())
    });
    deposit_thread
        .join()
        .map_err(|_| anyhow::anyhow!("deposit thread panicked"))??;
    progress_thread
        .join()
        .map_err(|_| anyhow::anyhow!("progress thread panicked"))??;

    let final_row = tbl(&db)
        .get_by_owner(DEPLOYMENT, owner)?
        .ok_or_else(|| anyhow::anyhow!("row vanished"))?;
    anyhow::ensure!(
        final_row.deposit == U256::from(1_000u64) + U256::from(N),
        "lost a top-up: deposit = {}",
        final_row.deposit
    );
    let final_progress = final_row
        .lane_progress(lane)
        .ok_or_else(|| anyhow::anyhow!("lane vanished"))?;
    anyhow::ensure!(
        final_progress.last_amount == U256::from(N) * U256::from(10u64),
        "watermark not fully advanced: last_amount = {}",
        final_progress.last_amount
    );
    Ok(())
}

/// A delegate lane of `signer` at `provider` in the pool `pool`.
fn delegate_lane(pool: u8, signer: u8, provider: u8) -> LaneKey {
    LaneKey {
        pool_id: PoolId::repeat_byte(pool),
        signer: Address::repeat_byte(signer),
        provider: Address::repeat_byte(provider),
    }
}

/// `progress` with `bytes` and `amount` as plain integers.
fn progress(bytes: u64, amount: u64) -> BuyerLaneProgress {
    BuyerLaneProgress {
        last_amount: U256::from(amount),
        last_bytes: U256::from(bytes),
    }
}

/// `true` if the delegate-lane table was never created.
fn delegate_table_absent(db: &Database) -> anyhow::Result<bool> {
    let read_txn = db.begin_read()?;
    Ok(matches!(
        read_txn.open_table(DELEGATE_LANE_TABLE),
        Err(redb::TableError::TableDoesNotExist(_))
    ))
}

/// Postcard encoding of `progress(0xdd, 0xbb)` as a delegate-lane record
/// (schema 1).
const GOLDEN_DELEGATE_LANE_HEX: &str = concat!(
    "01",                                                               // schema_version (varint)
    "00000000000000000000000000000000000000000000000000000000000000bb", // last_amount
    "00000000000000000000000000000000000000000000000000000000000000dd", // last_bytes
);

/// The delegate-lane record is a frozen on-disk format, as the buyer record
/// is ([`encode_is_byte_stable`]), and its bytes still decode.
#[test]
fn delegate_lane_encode_is_byte_stable() -> anyhow::Result<()> {
    let hex = hex_of(&encode_delegate_lane(progress(0xdd, 0xbb))?);
    anyhow::ensure!(
        hex == GOLDEN_DELEGATE_LANE_HEX,
        "the delegate-lane record's on-disk encoding changed.\n  got:  {hex}\n  want: \
         {GOLDEN_DELEGATE_LANE_HEX}",
    );
    let bytes: Vec<u8> = (0..GOLDEN_DELEGATE_LANE_HEX.len() / 2)
        .map(|i| {
            GOLDEN_DELEGATE_LANE_HEX
                .get(i * 2..i * 2 + 2)
                .ok_or_else(|| anyhow::anyhow!("odd-length golden hex"))
                .and_then(|b| u8::from_str_radix(b, 16).map_err(Into::into))
        })
        .collect::<anyhow::Result<_>>()?;
    anyhow::ensure!(
        decode_delegate_lane(delegate_lane(0x11, 0x22, 0x33), &bytes)? == progress(0xdd, 0xbb)
    );
    Ok(())
}

/// The key is the deployment, the pool, the signer and the provider, in that
/// order: the order the signer-prefix range scan relies on.
#[test]
fn delegate_key_is_deployment_pool_signer_provider() -> anyhow::Result<()> {
    let hex = hex_of(&delegate_key(DEPLOYMENT, delegate_lane(0x11, 0x22, 0x33)));
    let want = concat!(
        "0000000000066eee",                         // chain_id 421614
        "9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c", // payment_pool
        "1111111111111111111111111111111111111111111111111111111111111111", // pool_id
        "2222222222222222222222222222222222222222", // signer
        "3333333333333333333333333333333333333333", // provider
    );
    anyhow::ensure!(hex == want, "got:  {hex}\nwant: {want}");
    Ok(())
}

/// A delegate's first write creates its lane, a later advance moves it, and
/// a regression is refused and leaves it in place. No pool row and no owner
/// index entry is written.
#[test]
fn delegate_advance_creates_then_refuses_a_regression() -> anyhow::Result<()> {
    let (_d, db) = db()?;
    let lane = delegate_lane(0x11, 0x22, 0x33);
    anyhow::ensure!(
        tbl(&db).advance_delegate_progress(
            DEPLOYMENT,
            lane,
            BuyerLaneProgress {
                last_amount: U256::from(10u64),
                last_bytes: U256::from(100u64)
            }
        )? == AdvanceOutcome::Advanced
    );
    anyhow::ensure!(
        tbl(&db).advance_delegate_progress(
            DEPLOYMENT,
            lane,
            BuyerLaneProgress {
                last_amount: U256::from(20u64),
                last_bytes: U256::from(200u64)
            }
        )? == AdvanceOutcome::Advanced
    );
    anyhow::ensure!(matches!(
        tbl(&db).advance_delegate_progress(
            DEPLOYMENT,
            lane,
            BuyerLaneProgress {
                last_amount: U256::from(15u64),
                last_bytes: U256::from(300u64)
            }
        )?,
        AdvanceOutcome::Regressed(_)
    ));
    anyhow::ensure!(
        tbl(&db).delegate_lanes(DEPLOYMENT, lane.pool_id, lane.signer)?
            == vec![(lane.provider, progress(200, 20))]
    );
    anyhow::ensure!(
        table_absent(&db)?,
        "a delegate write created the pool table"
    );
    anyhow::ensure!(tbl(&db).get_by_pool_id(DEPLOYMENT, lane.pool_id)?.is_none());
    anyhow::ensure!(tbl(&db).get_by_owner(DEPLOYMENT, lane.signer)?.is_none());
    Ok(())
}

/// One owner's same-numbered pool on two deployments is two rows: the
/// primary key and the owner index both carry the deployment, so recording
/// the second leaves the first reachable, and forgetting one keeps the other.
#[test]
fn same_pool_id_on_two_deployments_does_not_collide() -> anyhow::Result<()> {
    let (_d, db) = db()?;
    let other = Deployment {
        chain_id: 84_532,
        ..DEPLOYMENT
    };
    let here = state(7);
    let mut there = state(7);
    there.deployment = other;
    there.deposit = U256::from(42u64);
    tbl(&db).record(&here)?;
    tbl(&db).record(&there)?;

    anyhow::ensure!(tbl(&db).load_all()?.pools.len() == 2);
    anyhow::ensure!(tbl(&db).get_by_pool_id(DEPLOYMENT, here.pool_id)? == Some(here.clone()));
    anyhow::ensure!(tbl(&db).get_by_pool_id(other, here.pool_id)? == Some(there.clone()));
    anyhow::ensure!(tbl(&db).get_by_owner(DEPLOYMENT, here.owner)? == Some(here.clone()));
    anyhow::ensure!(tbl(&db).get_by_owner(other, here.owner)? == Some(there.clone()));

    let lane = LaneKey {
        pool_id: here.pool_id,
        signer: here.owner,
        provider: Address::repeat_byte(0x5e),
    };
    anyhow::ensure!(
        tbl(&db).advance_progress(
            other,
            here.owner,
            here.pool_id,
            lane,
            BuyerLaneProgress {
                last_bytes: U256::from(9u64),
                last_amount: U256::from(9u64)
            },
            U256::ZERO
        )? == AdvanceOutcome::Advanced
    );
    anyhow::ensure!(
        tbl(&db).get_by_owner(DEPLOYMENT, here.owner)? == Some(here.clone()),
        "an advance on one deployment must not touch the other's row"
    );

    tbl(&db).forget(other, here.owner)?;
    anyhow::ensure!(tbl(&db).get_by_owner(other, here.owner)?.is_none());
    anyhow::ensure!(tbl(&db).get_by_owner(DEPLOYMENT, here.owner)? == Some(here));
    Ok(())
}

/// A row recorded under one deployment does not answer a lookup that names
/// another: the deployment is part of the identity, not a tag to check.
#[test]
fn a_lookup_on_another_deployment_finds_nothing() -> anyhow::Result<()> {
    let (_d, db) = db()?;
    let s = sample_state();
    tbl(&db).record(&s)?;
    let other = Deployment {
        payment_pool: Address::repeat_byte(0x9d),
        ..DEPLOYMENT
    };
    anyhow::ensure!(tbl(&db).get_by_owner(other, s.owner)?.is_none());
    anyhow::ensure!(tbl(&db).get_by_pool_id(other, s.pool_id)?.is_none());
    anyhow::ensure!(!tbl(&db).forget_if_pool(other, s.owner, s.pool_id)?);
    anyhow::ensure!(
        tbl(&db).add_deposit(other, s.owner, s.pool_id, U256::from(1u64))?
            == DepositOutcome::UnknownPool
    );
    Ok(())
}

/// The scan returns one signer's lanes in one pool on one deployment, every
/// provider in order, and nothing of another signer, pool, chain or contract.
#[test]
fn delegate_lanes_scan_one_signer_in_one_pool_on_one_deployment() -> anyhow::Result<()> {
    let (_d, db) = db()?;
    let mine_a = delegate_lane(0x11, 0x22, 0x0a);
    let mine_b = delegate_lane(0x11, 0x22, 0xfb);
    let other_signer = delegate_lane(0x11, 0x23, 0x0a);
    let lower_signer = delegate_lane(0x11, 0x21, 0xff);
    let other_pool = delegate_lane(0x12, 0x22, 0x0a);
    let other_chain = Deployment {
        chain_id: DEPLOYMENT.chain_id + 1,
        ..DEPLOYMENT
    };
    let other_contract = Deployment {
        payment_pool: Address::repeat_byte(0x9d),
        ..DEPLOYMENT
    };
    for (deployment, lane, amount) in [
        (DEPLOYMENT, mine_a, 1u64),
        (DEPLOYMENT, mine_b, 2),
        (DEPLOYMENT, other_signer, 4),
        (DEPLOYMENT, lower_signer, 8),
        (DEPLOYMENT, other_pool, 16),
        (other_chain, mine_a, 32),
        (other_contract, mine_a, 64),
    ] {
        let outcome = tbl(&db).advance_delegate_progress(
            deployment,
            lane,
            BuyerLaneProgress {
                last_amount: U256::from(amount),
                last_bytes: U256::from(amount),
            },
        )?;
        anyhow::ensure!(outcome == AdvanceOutcome::Advanced);
    }
    let got = tbl(&db).delegate_lanes(DEPLOYMENT, mine_a.pool_id, mine_a.signer)?;
    anyhow::ensure!(
        got == vec![
            (mine_a.provider, progress(1, 1)),
            (mine_b.provider, progress(2, 2)),
        ],
        "got {got:?}"
    );
    anyhow::ensure!(
        tbl(&db).delegate_lanes(other_chain, mine_a.pool_id, mine_a.signer)?
            == vec![(mine_a.provider, progress(32, 32))]
    );
    Ok(())
}

/// A read on a file with no delegate-lane table answers no lanes and does
/// not create the table.
#[test]
fn delegate_lanes_read_does_not_create_the_table() -> anyhow::Result<()> {
    let (_d, db) = db()?;
    anyhow::ensure!(
        tbl(&db)
            .delegate_lanes(DEPLOYMENT, PoolId::repeat_byte(1), Address::repeat_byte(2))?
            .is_empty()
    );
    anyhow::ensure!(delegate_table_absent(&db)?);
    Ok(())
}

/// A delegate lane survives a close and reopen.
#[test]
fn delegate_progress_survives_reopen() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("t.redb");
    let lane = delegate_lane(0x11, 0x22, 0x33);
    {
        let db = Database::create(&path)?;
        let _ = tbl(&db).advance_delegate_progress(
            DEPLOYMENT,
            lane,
            BuyerLaneProgress {
                last_amount: U256::from(70u64),
                last_bytes: U256::from(700u64),
            },
        )?;
    }
    let db = Database::create(&path)?;
    anyhow::ensure!(
        tbl(&db).delegate_lanes(DEPLOYMENT, lane.pool_id, lane.signer)?
            == vec![(lane.provider, progress(700, 70))]
    );
    Ok(())
}

/// Write `bytes` as the raw record of `lane` on [`DEPLOYMENT`], bypassing the
/// encoder, to stand for a damaged record.
fn insert_raw_delegate_lane(db: &Database, lane: LaneKey, bytes: &[u8]) -> anyhow::Result<()> {
    let write_txn = db.begin_write()?;
    {
        let mut table = write_txn.open_table(DELEGATE_LANE_TABLE)?;
        table.insert(&delegate_key(DEPLOYMENT, lane), bytes)?;
    }
    write_txn.commit()?;
    Ok(())
}

/// A damaged delegate record fails the read and the advance loudly, naming
/// the lane: undecodable bytes, a valid record with trailing bytes, and a
/// record of another schema version.
#[test]
fn a_damaged_delegate_record_fails_loudly() -> anyhow::Result<()> {
    let lane = delegate_lane(0x11, 0x22, 0x33);
    let valid = encode_delegate_lane(progress(0xdd, 0xbb))?;
    let mut trailing = valid.clone();
    trailing.push(0x00);
    let mut other_schema = valid.clone();
    if let Some(version) = other_schema.first_mut() {
        *version = 0x02;
    }
    for (bytes, schema) in [
        (vec![0xff; 3], false),
        (trailing, false),
        (other_schema, true),
    ] {
        let (_d, db) = db()?;
        insert_raw_delegate_lane(&db, lane, &bytes)?;
        let read = tbl(&db).delegate_lanes(DEPLOYMENT, lane.pool_id, lane.signer);
        let advance = tbl(&db).advance_delegate_progress(DEPLOYMENT, lane, progress(0xee, 0xcc));
        for result in [read.map(|_| ()), advance.map(|_| ())] {
            match (result, schema) {
                (Err(StoreError::Corrupt { detail, .. }), false) => anyhow::ensure!(
                    detail.contains("delegate lane") && detail.contains(&lane.provider.to_string()),
                    "the error names the lane: {detail}"
                ),
                (Err(StoreError::UnsupportedSchema { found: 2, .. }), true) => {}
                (other, _) => anyhow::bail!("{bytes:02x?} read as {other:?}"),
            }
        }
    }
    Ok(())
}

/// An advance to the recorded totals is an idempotent re-record, and an
/// advance behind on the amount alone is refused, as on a pool row.
#[test]
fn delegate_advance_accepts_equal_totals_and_refuses_a_lower_amount() -> anyhow::Result<()> {
    let (_d, db) = db()?;
    let lane = delegate_lane(0x11, 0x22, 0x33);
    for _ in 0..2 {
        anyhow::ensure!(
            tbl(&db).advance_delegate_progress(DEPLOYMENT, lane, progress(200, 20))?
                == AdvanceOutcome::Advanced
        );
    }
    anyhow::ensure!(matches!(
        tbl(&db).advance_delegate_progress(DEPLOYMENT, lane, progress(300, 19))?,
        AdvanceOutcome::Regressed(_)
    ));
    Ok(())
}

/// The lane-salt table's name and value width are frozen on-disk identifiers:
/// a rename or a resize loses every data dir's salt, and with it the signer
/// its recorded lanes name (#2468).
#[test]
fn lane_salt_table_is_frozen() {
    use redb::TableHandle;
    assert_eq!(LANE_SALT_TABLE.name(), "buyer_lane_salt_v1");
    assert_eq!(LANE_SALT_KEY, "lane_salt");
    assert_eq!(LANE_SALT_LEN, 32);
}

/// Two `lane_salt` calls on one file return the first salt written, and
/// the salt survives the database closing and opening again.
#[test]
fn lane_salt_is_written_once() -> anyhow::Result<()> {
    let dir = TempDir::new()?;
    let path = dir.path().join("buyer.redb");
    let salt = {
        let db = Database::create(&path)?;
        let table = BuyerPoolTable::new(&db);
        let salt = table.lane_salt()?;
        anyhow::ensure!(table.lane_salt()? == salt, "a second call changed the salt");
        salt
    };
    let db = Database::create(&path)?;
    anyhow::ensure!(
        BuyerPoolTable::new(&db).lane_salt()? == salt,
        "a reopen changed the salt"
    );
    Ok(())
}

/// The write-probe table's name and key are frozen on-disk identifiers, as the
/// other tables' are.
#[test]
fn write_probe_table_is_frozen() {
    use redb::TableHandle;
    assert_eq!(WRITE_PROBE_TABLE.name(), "buyer_write_probe_v1");
    assert_eq!(WRITE_PROBE_KEY, "probes");
}

/// How many probes `db` committed.
fn probes(db: &Database) -> anyhow::Result<Option<u64>> {
    let table = db.begin_read()?.open_table(WRITE_PROBE_TABLE)?;
    Ok(table.get(WRITE_PROBE_KEY)?.map(|guard| guard.value()))
}

/// Each `confirm_writable` commits a changed value, so no probe is a commit
/// with nothing to write, and it leaves the pool rows and the owner index as
/// they are.
#[test]
fn confirm_writable_commits_a_change_and_no_row() -> anyhow::Result<()> {
    let (_dir, db) = db()?;
    let table = tbl(&db);
    table.confirm_writable()?;
    anyhow::ensure!(probes(&db)? == Some(1), "the first probe committed");
    anyhow::ensure!(table.load_all()? == BuyerLoad::default(), "no row appears");

    let row = sample_state();
    table.record(&row)?;
    table.confirm_writable()?;
    anyhow::ensure!(probes(&db)? == Some(2), "the second probe committed");
    anyhow::ensure!(
        table.get_by_owner(DEPLOYMENT, row.owner)? == Some(row),
        "the row is unchanged"
    );
    Ok(())
}

/// A `redb` backend in memory that refuses every write once `full` is set, as
/// a full disk does. Reads keep answering.
#[derive(Debug)]
struct FillingBackend {
    inner: redb::backends::InMemoryBackend,
    full: std::sync::Arc<std::sync::atomic::AtomicBool>,
}

impl FillingBackend {
    fn refuse_if_full(&self) -> Result<(), redb::BackendError> {
        if self.full.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(std::io::Error::from(std::io::ErrorKind::StorageFull).into());
        }
        Ok(())
    }
}

impl redb::StorageBackend for FillingBackend {
    fn len(&self) -> Result<u64, redb::BackendError> {
        self.inner.len()
    }
    fn read(&self, offset: u64, out: &mut [u8]) -> Result<(), redb::BackendError> {
        self.inner.read(offset, out)
    }
    fn set_len(&self, len: u64) -> Result<(), redb::BackendError> {
        self.refuse_if_full()?;
        self.inner.set_len(len)
    }
    fn sync_data(&self) -> Result<(), redb::BackendError> {
        self.refuse_if_full()?;
        self.inner.sync_data()
    }
    fn write(&self, offset: u64, data: &[u8]) -> Result<(), redb::BackendError> {
        self.refuse_if_full()?;
        self.inner.write(offset, data)
    }
}

/// A `redb` database on a [`FillingBackend`], and the switch that fills it.
fn filling_db() -> anyhow::Result<(Database, std::sync::Arc<std::sync::atomic::AtomicBool>)> {
    let full = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let db = Database::builder().create_with_backend(FillingBackend {
        inner: redb::backends::InMemoryBackend::new(),
        full: std::sync::Arc::clone(&full),
    })?;
    Ok((db, full))
}

/// An `add_deposit` of zero is the first write on a disk that is full, and it
/// fails: it reaches the disk although the row does not change.
#[test]
fn a_zero_credit_alone_fails_on_a_full_disk() -> anyhow::Result<()> {
    let (db, full) = filling_db()?;
    let table = tbl(&db);
    let row = sample_state();
    table.record(&row)?;
    full.store(true, std::sync::atomic::Ordering::SeqCst);
    anyhow::ensure!(matches!(
        table.add_deposit(DEPLOYMENT, row.owner, row.pool_id, U256::ZERO),
        Err(StoreError::Backend(_))
    ));
    Ok(())
}

/// A file whose pool table or owner index does not open could not record an
/// opened pool, so `confirm_writable` fails on it and commits no probe.
#[test]
fn confirm_writable_fails_when_a_pool_table_does_not_open() -> anyhow::Result<()> {
    use redb::TableHandle;

    for name in [BUYER_POOL_TABLE.name(), BUYER_OWNER_INDEX_TABLE.name()] {
        let (_dir, db) = db()?;
        // The same name with other types: `redb` refuses to open it as ours.
        let other: TableDefinition<'_, u64, u64> = TableDefinition::new(name);
        let write_txn = db.begin_write()?;
        write_txn.open_table(other)?.insert(1, 1)?;
        write_txn.commit()?;
        anyhow::ensure!(
            matches!(tbl(&db).confirm_writable(), Err(StoreError::Backend(_))),
            "{name}: the probe must fail"
        );
        anyhow::ensure!(
            matches!(
                db.begin_read()?.open_table(WRITE_PROBE_TABLE),
                Err(redb::TableError::TableDoesNotExist(_))
            ),
            "{name}: nothing was committed"
        );
    }
    Ok(())
}

/// On a disk that fills up, reads keep answering with the last committed row
/// while both writes a caller checks before it sends a transaction fail:
/// `confirm_writable`, and an `add_deposit` of zero. They keep failing after
/// space returns, until the file is opened again, so a caller that checks
/// before each send sends nothing in between.
#[test]
fn a_full_disk_fails_the_writes_that_precede_a_send() -> anyhow::Result<()> {
    use std::sync::atomic::Ordering;

    let (db, full) = filling_db()?;
    let table = tbl(&db);
    let row = sample_state();
    table.record(&row)?;

    for is_full in [true, false] {
        full.store(is_full, Ordering::SeqCst);
        anyhow::ensure!(
            matches!(table.confirm_writable(), Err(StoreError::Backend(_))),
            "full={is_full}: the probe must fail"
        );
        anyhow::ensure!(
            matches!(
                table.add_deposit(DEPLOYMENT, row.owner, row.pool_id, U256::ZERO),
                Err(StoreError::Backend(_))
            ),
            "full={is_full}: a zero credit must fail"
        );
        anyhow::ensure!(
            table.get_by_owner(DEPLOYMENT, row.owner)?.as_ref() == Some(&row),
            "full={is_full}: the committed row still reads"
        );
    }
    Ok(())
}
