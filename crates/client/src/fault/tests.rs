use super::{FatalScope, Fault, HealExhausted, LaneBuildFault, PoolOpenRefused, classify};
use crate::driver::PoolExhausted;
use crate::{BlobTooLarge, LocalPullFault, UpstreamRefused, UpstreamVoucherRejected};
use decdn_protocol::client::{StreamError, VoucherRejectReason};

/// An export destination write that failed with an I/O error of `kind`.
fn export_fault(kind: std::io::ErrorKind) -> anyhow::Error {
    anyhow::Error::from(decdn_bao_range::RangedStoreError::Backend(Box::new(
        crate::ranged_store::ExportFault(Box::new(std::io::Error::from(kind))),
    )))
}

fn refusal(error: StreamError) -> anyhow::Error {
    anyhow::Error::new(UpstreamRefused::mid_stream(error))
}

fn rejected(reason: VoucherRejectReason) -> anyhow::Error {
    anyhow::Error::new(UpstreamVoucherRejected {
        reason,
        bundle: None,
    })
}

/// Only a local fault ends the command; no node's refusal does.
#[test]
fn a_local_fault_ends_the_command() {
    let local = anyhow::anyhow!("store write").context(LocalPullFault);
    assert_eq!(classify(&local), Fault::Fatal(FatalScope::Command));
}

/// An unhealed funding rejection acts as `Unfunded` from its source; every
/// other unhealed rejection acts as `Declined` (ADR 005 §`VoucherRejected`
/// semantics). Neither ends the fetch on its own.
#[test]
fn an_unhealed_rejection_scopes_to_its_source() {
    for reason in [
        VoucherRejectReason::SpendingCapExhausted,
        VoucherRejectReason::CapabilityExpired,
        VoucherRejectReason::PoolExhausted,
        VoucherRejectReason::SignerCapExhausted,
    ] {
        assert_eq!(
            classify(&rejected(reason)),
            Fault::Unaffordable,
            "{reason:?}"
        );
        assert_eq!(super::declining_rejection(&rejected(reason)), None);
    }
    for reason in [
        VoucherRejectReason::BadSignature,
        VoucherRejectReason::WrongSigner,
        VoucherRejectReason::Underpaid,
        VoucherRejectReason::UnderFold,
        VoucherRejectReason::AmountRegression,
    ] {
        assert_eq!(classify(&rejected(reason)), Fault::Source, "{reason:?}");
        assert_eq!(
            super::declining_rejection(&rejected(reason)),
            Some(reason),
            "{reason:?}"
        );
        let mid_stream = refusal(StreamError::VoucherRejected {
            reason,
            bundle: None,
        });
        assert_eq!(super::declining_rejection(&mid_stream), Some(reason));
    }
    let stop = anyhow::Error::new(crate::source_set::NoNodeWillServe { reasons: vec![] });
    assert_eq!(classify(&stop), Fault::Fatal(FatalScope::Item));
}

/// A watermark rejection that healed the lane ledger after the lane spent
/// its resume budget (#2257) only cools its source: the range moves on,
/// and the source does not decline the fetch.
#[test]
fn a_rejection_healed_past_the_resume_budget_is_the_sources() {
    for reason in [
        VoucherRejectReason::UnderFold,
        VoucherRejectReason::AmountRegression,
        VoucherRejectReason::Underpaid,
    ] {
        let err = rejected(reason).context(HealExhausted);
        assert_eq!(classify(&err), Fault::Source, "{reason:?}");
        assert_eq!(super::declining_rejection(&err), None, "{reason:?}");
        assert!(
            err.downcast_ref::<UpstreamVoucherRejected>().is_some(),
            "the marker keeps the rejection in the chain"
        );
    }
}

#[test]
fn a_full_disk_ends_the_command() {
    let io = std::io::Error::from(std::io::ErrorKind::StorageFull);
    let err = anyhow::Error::new(io).context("write .partial");
    assert_eq!(classify(&err), Fault::Fatal(FatalScope::Command));
}

#[test]
fn an_over_cap_blob_ends_only_its_item() {
    let err = anyhow::Error::new(BlobTooLarge {
        reached: 1 << 40,
        ceiling: 1 << 20,
    });
    assert_eq!(classify(&err), Fault::Fatal(FatalScope::Item));
}

#[test]
fn a_dry_pool_marks_the_source_unaffordable() {
    let dry = anyhow::Error::new(PoolExhausted {
        gap_start: 0,
        gap_len: 1 << 20,
    });
    assert_eq!(classify(&dry), Fault::Unaffordable);
    assert_eq!(
        classify(&refusal(StreamError::Unfunded)),
        Fault::Unaffordable
    );
}

#[test]
fn a_lane_build_error_is_transient() {
    let err = anyhow::Error::new(LaneBuildFault(anyhow::anyhow!("rpc timed out")));
    assert_eq!(classify(&err), Fault::Transient);
}

/// A wallet short of USDC is not fixed by a retry, so it reads like a dry
/// pool: the funding recovery step that meets it ends "funding needed".
#[test]
fn a_wallet_shortfall_is_unaffordable() {
    let short = anyhow::anyhow!("submit topUp: transfer amount exceeds balance")
        .context(crate::buyer_pool::WalletShortfall);
    assert_eq!(classify(&short), Fault::Unaffordable);
}

/// A recovery step that opened a new pool ends this pass of the command: no
/// lane can pay from the new pool, and the caller runs the remaining work
/// again against it.
#[test]
fn a_replaced_pool_ends_the_command_pass() {
    let replaced = anyhow::Error::new(crate::PoolReplaced {
        closed: alloy::primitives::B256::repeat_byte(1),
        opened: alloy::primitives::B256::repeat_byte(2),
    });
    assert_eq!(classify(&replaced), Fault::Fatal(FatalScope::Command));
}

/// The pacer's refusal of a lane whose deposit cannot cover the next voucher
/// prices the source out at the current deposit, like a node's `Unfunded`
/// refusal: it never cools the source as a delivery fault.
#[test]
fn a_dry_lane_is_unaffordable() {
    let dry = anyhow::Error::new(crate::PoolExhausted {
        gap_start: 0,
        gap_len: 1,
    });
    assert_eq!(classify(&dry), Fault::Unaffordable);
}

/// A lane build never blames its source and retries, unless what failed
/// it is fatal on its own: a pool that cannot pay and cannot be funded.
#[test]
fn a_lane_build_takes_its_cause_only_when_fatal() {
    let unaffordable = anyhow::Error::new(crate::source_set::NoAffordableSource {
        deposit: alloy::primitives::U256::ZERO,
    })
    .context("buyer pool has no unspent deposit, and the wallet cannot fund a top-up");
    assert_eq!(
        classify(&anyhow::Error::new(LaneBuildFault(unaffordable))),
        Fault::Fatal(FatalScope::Command)
    );
    let short = anyhow::anyhow!("no USDC").context(crate::buyer_pool::WalletShortfall);
    assert_eq!(
        classify(&anyhow::Error::new(LaneBuildFault(short))),
        Fault::Transient
    );
}

/// A `topUp` or `openPool` that may have escrowed USDC no record credits
/// ends the command, whether it surfaces from a lane build (which otherwise
/// retries) or from a funding recovery step: a retry escrows again.
#[test]
fn a_possibly_escrowed_deposit_ends_the_command() {
    let tx = alloy::primitives::TxHash::repeat_byte(0xab);
    let untracked =
        || crate::buyer_pool::escrowed_but_untracked("pool 0x01 topped up by 5 µUSDC", tx, "disk");
    let unconfirmed = || {
        anyhow::anyhow!("receipt timed out").context(crate::buyer_pool::TopUpUnconfirmed {
            tx: Some(tx),
            nonce: 7,
        })
    };
    let maybe_broadcast = anyhow::anyhow!("submit topUp: connection reset")
        .context(crate::buyer_pool::TopUpUnconfirmed { tx: None, nonce: 7 });
    let open_unconfirmed =
        anyhow::anyhow!("await openPool receipt").context(crate::buyer_pool::OpenUnconfirmed {
            tx: Some(tx),
            nonce: 7,
        });
    for (name, err) in [
        ("untracked", untracked()),
        ("unconfirmed", unconfirmed()),
        ("maybe broadcast", maybe_broadcast),
        ("open unconfirmed", open_unconfirmed),
        (
            "untracked lane build",
            anyhow::Error::new(LaneBuildFault(untracked())),
        ),
        (
            "unconfirmed lane build",
            anyhow::Error::new(LaneBuildFault(unconfirmed())),
        ),
    ] {
        assert_eq!(
            classify(&err),
            Fault::Fatal(FatalScope::Command),
            "{name}: {err:#}"
        );
    }
}

/// A run that holds an untracked escrow refuses every later `openPool` and
/// `topUp`. The refusal ends the command, from a lane build too, and names the
/// held escrow's tx. Yet it escrowed nothing: the build error the acquire's
/// drain reads is not an escrow it reports.
#[test]
fn a_refusal_after_an_untracked_escrow_ends_the_command() -> anyhow::Result<()> {
    let tx = alloy::primitives::TxHash::repeat_byte(0xab);
    let funding = crate::funding::RunFunding::default();
    funding
        .escrows()
        .hold_untracked(&crate::buyer_pool::escrowed_but_untracked(
            "pool 0x01 topped up by 5 µUSDC",
            tx,
            "disk",
        ));
    let refused = || {
        funding
            .refuse_after_untracked()
            .err()
            .ok_or_else(|| anyhow::anyhow!("the run holds an untracked escrow"))
    };
    for (name, err) in [
        ("refusal", refused()?),
        (
            "refused lane build",
            anyhow::Error::new(LaneBuildFault(refused()?)),
        ),
    ] {
        assert_eq!(
            classify(&err),
            Fault::Fatal(FatalScope::Command),
            "{name}: {err:#}"
        );
        assert!(
            format!("{err:#}").contains(&tx.to_string()),
            "{name}: {err:#}"
        );
    }
    let bare = refused()?;
    assert!(!super::escrow_untracked(&bare), "{bare:#}");
    Ok(())
}

#[test]
fn delivery_faults_are_the_sources() {
    for error in [StreamError::NotFound, StreamError::Declined] {
        assert_eq!(
            classify(&refusal(error.clone())),
            Fault::Source,
            "{error:?}"
        );
    }
    assert_eq!(
        classify(&anyhow::anyhow!("connection reset")),
        Fault::Source
    );
}

#[test]
fn not_found_is_a_source_fault_that_says_absent() {
    let err = refusal(StreamError::NotFound);
    assert_eq!(classify(&err), Fault::Source);
    assert!(super::says_absent(&err));
    assert!(!super::says_absent(&refusal(StreamError::Unfunded)));
}

#[test]
fn unanimous_stops_are_fatal_with_their_scope() {
    use crate::source_set::NoAffordableSource;
    let dry = anyhow::Error::new(NoAffordableSource {
        deposit: alloy::primitives::U256::ZERO,
    });
    assert_eq!(classify(&dry), Fault::Fatal(FatalScope::Command));
    let absent = anyhow::Error::new(crate::source_set::NoSourceHasBlob);
    assert_eq!(classify(&absent), Fault::Fatal(FatalScope::Item));
}

/// `classify` reads the markers in a fixed order, and the order is the
/// meaning when an error carries more than one: a local fault outranks any
/// node's refusal, a heal past the resume budget outranks the funding reason
/// of the rejection it carries, and a voucher rejection's reason outranks the
/// refusal class around it.
#[test]
fn stacked_markers_classify_in_a_fixed_order() {
    let local = refusal(StreamError::Unfunded).context(LocalPullFault);
    assert_eq!(classify(&local), Fault::Fatal(FatalScope::Command));

    let healed = rejected(VoucherRejectReason::SpendingCapExhausted).context(HealExhausted);
    assert_eq!(classify(&healed), Fault::Source);

    let funding_inside_a_decline = rejected(VoucherRejectReason::SignerCapExhausted)
        .context(UpstreamRefused::mid_stream(StreamError::Declined));
    assert_eq!(classify(&funding_inside_a_decline), Fault::Unaffordable);
}

/// A source failing or a stop only the human can fix `warns()`; a deposit wait
/// and a chain-side retry do not (#2331).
#[test]
fn only_source_and_fatal_faults_warn() {
    assert!(Fault::Source.warns());
    assert!(Fault::Fatal(FatalScope::Command).warns());
    assert!(Fault::Fatal(FatalScope::Item).warns());
    assert!(!Fault::Unaffordable.warns());
    assert!(!Fault::Transient.warns());
}

/// #2675: a refused `openPool` ends the command, bare or from a lane build,
/// and [`PoolOpenRefused::find`] names it through the [`LaneBuildFault`]
/// wrapper and through context.
#[test]
fn a_refused_open_is_fatal_and_found_through_a_lane_build() {
    let refused = PoolOpenRefused {
        deposit: alloy::primitives::U256::from(10_000_000u64),
    };
    let bare = anyhow::Error::new(refused).context("fetch the manifest");
    let built = anyhow::Error::new(LaneBuildFault(anyhow::Error::new(refused)))
        .context("fetch the manifest");
    for err in [&bare, &built] {
        assert_eq!(classify(err), Fault::Fatal(FatalScope::Command), "{err:#}");
        assert_eq!(PoolOpenRefused::find(err), Some(&refused), "{err:#}");
    }
    assert_eq!(
        PoolOpenRefused::find(&anyhow::anyhow!("rpc timed out")),
        None
    );
}

/// A node refusing this client's timestamp is neither fatal nor typed away:
/// it is the source's, so the fetch moves to another node, and
/// `refuses_timestamp` lets the source set count it as a decline rather than a
/// delivery fault. One node can send the code at will, so it never ends the
/// command.
#[test]
fn a_timestamp_refusal_is_the_sources_and_never_fatal() {
    let err = anyhow::Error::new(crate::UpstreamTimestampRejected { label: None })
        .context("read stream response");
    assert_eq!(classify(&err), Fault::Source);
    assert!(super::refuses_timestamp(&err));
    assert!(!super::refuses_timestamp(&refusal(StreamError::Declined)));
}

/// A stream another operator signed than the lane pays is this side's
/// refusal of the offer: no reputation fault, and no unreachable source.
#[test]
fn an_operator_mismatch_is_a_refused_offer() {
    let err = anyhow::Error::new(crate::OperatorMismatch {
        lane: alloy::primitives::Address::repeat_byte(1),
        signed: alloy::primitives::Address::repeat_byte(2),
    });
    let v = super::verdict(&err);
    assert_eq!(v.fault, Fault::Source);
    assert_eq!(v.cause, super::Cause::OfferRefused);
    assert!(!v.cause.blames_source());
}

/// Only corruption, a dead connection and a silent source blame the source.
/// This side's own deadline, policy, clock and faults, and a source's load
/// refusals, never do, though the loop still moves the range away.
#[test]
fn only_a_delivery_failure_blames_the_source() {
    use super::{Cause, RefusalCause, verdict};
    use std::time::Duration;
    let cases: Vec<(anyhow::Error, Fault, Cause)> = vec![
        (
            anyhow::Error::new(crate::HashMismatch),
            Fault::Source,
            Cause::Corruption,
        ),
        (
            anyhow::Error::new(crate::OverDelivered {
                sent: Some(10),
                promised: 5,
            }),
            Fault::Source,
            Cause::Corruption,
        ),
        (
            anyhow::anyhow!("connection lost"),
            Fault::Source,
            Cause::Unreachable,
        ),
        (
            anyhow::Error::new(crate::PullStalled {
                after: Duration::from_secs(1),
                floor_bps: 0,
            }),
            Fault::Source,
            Cause::Stalled,
        ),
        (
            anyhow::Error::new(crate::PullTimeout {
                after: Duration::from_secs(1),
            }),
            Fault::Source,
            Cause::OurDeadline,
        ),
        (
            anyhow::Error::new(crate::UpstreamTimestampRejected { label: None }),
            Fault::Source,
            Cause::TimestampRejected,
        ),
        (
            anyhow::Error::new(super::OfferRefused("no attestation")),
            Fault::Source,
            Cause::OfferRefused,
        ),
        (
            refusal(StreamError::NotFound),
            Fault::Source,
            Cause::Refused(RefusalCause::Transient),
        ),
        (
            refusal(StreamError::Declined),
            Fault::Source,
            Cause::Refused(RefusalCause::DurableMiss),
        ),
        (
            rejected(VoucherRejectReason::BadSignature),
            Fault::Source,
            Cause::OurFault,
        ),
        (
            rejected(VoucherRejectReason::WrongPool),
            Fault::Source,
            Cause::DeadLane(VoucherRejectReason::WrongPool),
        ),
        (
            rejected(VoucherRejectReason::PoolExhausted),
            Fault::Unaffordable,
            Cause::VoucherRetryable(VoucherRejectReason::PoolExhausted),
        ),
        (
            anyhow::Error::new(LaneBuildFault(anyhow::anyhow!("rpc down"))),
            Fault::Transient,
            Cause::LaneBuild,
        ),
        (
            anyhow::anyhow!("disk full").context(decdn_bao_range::StoreFault),
            Fault::Fatal(FatalScope::Command),
            Cause::OurFault,
        ),
        (
            anyhow::Error::from(std::io::Error::from(std::io::ErrorKind::StorageFull))
                .context("store import of a blob"),
            Fault::Fatal(FatalScope::Command),
            Cause::OurFault,
        ),
    ];
    for (err, fault, cause) in cases {
        let judged = verdict(&err);
        assert_eq!((judged.fault, judged.cause), (fault, cause), "{err:#}");
        assert_eq!(
            cause.blames_source(),
            matches!(
                cause,
                Cause::Corruption | Cause::Unreachable | Cause::Stalled
            ),
            "{err:#}"
        );
    }
}

/// A chain read that fails says nothing about the node's rejection: the source
/// cools, and nothing is held against it.
#[test]
fn a_failed_chain_read_cools_the_source_without_blame() {
    let judged = super::verdict(
        &rejected(VoucherRejectReason::AmountRegression).context(super::ChainReadFailed),
    );
    assert_eq!(
        (judged.fault, judged.cause),
        (Fault::Source, super::Cause::ChainRead)
    );
    assert!(!judged.cause.blames_source());
}

/// A source that is far slower than another one is at fault. One below this
/// side's speed target is not: this side's link may be the slow part. Both
/// cool.
#[test]
fn only_a_source_slower_than_another_is_blamed_for_its_speed() {
    use super::SourceTooSlow::{BelowTarget, BesideFaster};
    use super::{Cause, Fault, verdict};

    for (why, cause, blames) in [
        (BesideFaster { rate: 1, faster: 4 }, Cause::Stalled, true),
        (
            BelowTarget { rate: 1, target: 2 },
            Cause::BelowTarget,
            false,
        ),
    ] {
        let judged = verdict(&anyhow::Error::new(why));
        assert_eq!((judged.fault, judged.cause), (Fault::Source, cause));
        assert_eq!(cause.blames_source(), blames);
    }
}

/// A local fault outranks every arm that blames the source: a broken signer
/// or a failing store meets every source alike.
#[test]
fn a_local_fault_outranks_every_arm_that_blames_the_source() {
    let err = anyhow::Error::new(crate::HashMismatch).context(LocalPullFault);
    let judged = super::verdict(&err);
    assert_eq!(judged.fault, Fault::Fatal(FatalScope::Command));
    assert!(!judged.cause.blames_source());
}

/// A failure to write one entry's export destination ends that entry when the
/// file alone is at fault. A full or read-only disk, and a store fault of the
/// same I/O kind, end the command.
#[test]
fn an_export_destination_fault_ends_only_its_entry() {
    use std::io::ErrorKind;
    let store_write =
        |kind| anyhow::Error::from(std::io::Error::from(kind)).context("store import of a blob");
    let cases = [
        (export_fault(ErrorKind::PermissionDenied), FatalScope::Item),
        (export_fault(ErrorKind::IsADirectory), FatalScope::Item),
        (export_fault(ErrorKind::FileTooLarge), FatalScope::Item),
        (export_fault(ErrorKind::StorageFull), FatalScope::Command),
        (
            export_fault(ErrorKind::ReadOnlyFilesystem),
            FatalScope::Command,
        ),
        (
            store_write(ErrorKind::PermissionDenied),
            FatalScope::Command,
        ),
        (store_write(ErrorKind::FileTooLarge), FatalScope::Command),
    ];
    for (err, scope) in cases {
        let judged = super::verdict(&err);
        assert_eq!(
            (judged.fault, judged.cause),
            (Fault::Fatal(scope), super::Cause::OurFault),
            "{err:#}"
        );
    }
}

/// A stall under a throughput floor names the rate the upstream missed, and one
/// with no floor names the silence.
#[test]
fn a_stall_names_the_floor_it_missed() {
    let stalled = |floor_bps| crate::PullStalled {
        after: std::time::Duration::from_secs(20),
        floor_bps,
    };
    assert_eq!(
        stalled(65_536).to_string(),
        "upstream stalled: under the minimum of 65536 bytes/s over 20s"
    );
    assert_eq!(
        stalled(0).to_string(),
        "upstream stalled: no progress for 20s"
    );
}
