use super::*;
use alloy::primitives::{address, b256, keccak256};
use alloy::signers::local::PrivateKeySigner;

fn sample_capability() -> Capability {
    Capability {
        signer: address!("00000000000000000000000000000000000000a1"),
        spending_cap: 10_000_000u64,
        pool_id: b256!("11223344556677889900aabbccddeeff00112233445566778899aabbccddeeff"),
        expiry: 1_900_000_000,
    }
}

fn sample_domain() -> Eip712Domain {
    voucher_domain(
        421_614,
        address!("0000000000000000000000000000000000001234"),
    )
}

fn err_of<T: std::fmt::Debug, E>(r: Result<T, E>) -> anyhow::Result<E> {
    r.err()
        .ok_or_else(|| anyhow::anyhow!("expected error, got Ok"))
}

#[test]
fn sign_then_recover_is_the_owner() -> anyhow::Result<()> {
    let owner = PrivateKeySigner::random();
    let domain = sample_domain();
    let signed = sample_capability().sign(&owner, &domain)?;
    let recovered = signed.recover_owner(&domain)?;
    anyhow::ensure!(recovered == owner.address(), "must recover the owner");
    signed.verify_owner(owner.address(), &domain)?;
    Ok(())
}

#[test]
fn wrong_owner_rejected() -> anyhow::Result<()> {
    let owner = PrivateKeySigner::random();
    let other = PrivateKeySigner::random().address();
    let domain = sample_domain();
    let signed = sample_capability().sign(&owner, &domain)?;
    let err = err_of(signed.verify_owner(other, &domain))?;
    anyhow::ensure!(
        matches!(err, CapabilityError::WrongOwner { .. }),
        "expected WrongOwner, got: {err:?}"
    );
    Ok(())
}

#[test]
fn tampered_signer_rejected() -> anyhow::Result<()> {
    let owner = PrivateKeySigner::random();
    let domain = sample_domain();
    let mut signed = sample_capability().sign(&owner, &domain)?;
    signed.capability.signer = address!("000000000000000000000000000000000000dead");
    let err = err_of(signed.verify_owner(owner.address(), &domain))?;
    anyhow::ensure!(matches!(err, CapabilityError::WrongOwner { .. }), "{err:?}");
    Ok(())
}

#[test]
fn tampered_spending_cap_rejected() -> anyhow::Result<()> {
    let owner = PrivateKeySigner::random();
    let domain = sample_domain();
    let mut signed = sample_capability().sign(&owner, &domain)?;
    signed.capability.spending_cap += 1;
    let err = err_of(signed.verify_owner(owner.address(), &domain))?;
    anyhow::ensure!(matches!(err, CapabilityError::WrongOwner { .. }), "{err:?}");
    Ok(())
}

#[test]
fn tampered_pool_id_rejected() -> anyhow::Result<()> {
    let owner = PrivateKeySigner::random();
    let domain = sample_domain();
    let mut signed = sample_capability().sign(&owner, &domain)?;
    signed.capability.pool_id = B256::ZERO;
    let err = err_of(signed.verify_owner(owner.address(), &domain))?;
    anyhow::ensure!(matches!(err, CapabilityError::WrongOwner { .. }), "{err:?}");
    Ok(())
}

#[test]
fn tampered_expiry_rejected() -> anyhow::Result<()> {
    let owner = PrivateKeySigner::random();
    let domain = sample_domain();
    let mut signed = sample_capability().sign(&owner, &domain)?;
    signed.capability.expiry += 1;
    let err = err_of(signed.verify_owner(owner.address(), &domain))?;
    anyhow::ensure!(matches!(err, CapabilityError::WrongOwner { .. }), "{err:?}");
    Ok(())
}

#[test]
fn high_s_capability_signature_rejected() -> anyhow::Result<()> {
    let owner = PrivateKeySigner::random();
    let domain = sample_domain();
    let signed = sample_capability().sign(&owner, &domain)?;
    let twin = SignedCapability {
        signature: crate::sig_canon::high_s_twin(&signed.signature),
        ..signed
    };
    anyhow::ensure!(
        twin.recover_owner(&domain) == Err(CapabilityError::InvalidSignature),
        "high-s capability twin must be rejected"
    );
    Ok(())
}

/// A signer that answers with the high-`s` twin of a local key's signature,
/// as a remote signer may.
struct HighSSigner(PrivateKeySigner);

#[async_trait::async_trait]
impl Signer for HighSSigner {
    async fn sign_hash(&self, hash: &B256) -> alloy::signers::Result<Signature> {
        Ok(crate::sig_canon::high_s_twin(&self.0.sign_hash_sync(hash)?))
    }

    fn address(&self) -> Address {
        self.0.address()
    }

    fn chain_id(&self) -> Option<u64> {
        None
    }

    fn set_chain_id(&mut self, _chain_id: Option<u64>) {}
}

#[tokio::test]
async fn async_sign_matches_sync_sign() -> anyhow::Result<()> {
    let owner = PrivateKeySigner::random();
    let domain = sample_domain();
    let signed = sample_capability().sign_async(&owner, &domain).await?;
    anyhow::ensure!(
        signed == sample_capability().sign(&owner, &domain)?,
        "a local key signs deterministically"
    );
    Ok(())
}

#[tokio::test]
async fn async_sign_normalizes_high_s() -> anyhow::Result<()> {
    let owner = HighSSigner(PrivateKeySigner::random());
    let domain = sample_domain();
    let signed = sample_capability().sign_async(&owner, &domain).await?;
    signed.verify_owner(owner.address(), &domain)?;
    Ok(())
}

#[test]
fn different_chain_id_rejected() -> anyhow::Result<()> {
    let owner = PrivateKeySigner::random();
    let domain_a = sample_domain();
    let domain_b = voucher_domain(1, address!("0000000000000000000000000000000000001234"));
    let signed = sample_capability().sign(&owner, &domain_a)?;
    let err = err_of(signed.verify_owner(owner.address(), &domain_b))?;
    anyhow::ensure!(matches!(err, CapabilityError::WrongOwner { .. }), "{err:?}");
    Ok(())
}

#[test]
fn different_verifying_contract_rejected() -> anyhow::Result<()> {
    let owner = PrivateKeySigner::random();
    let domain_a = sample_domain();
    let domain_b = voucher_domain(
        421_614,
        address!("0000000000000000000000000000000000005678"),
    );
    let signed = sample_capability().sign(&owner, &domain_a)?;
    let err = err_of(signed.verify_owner(owner.address(), &domain_b))?;
    anyhow::ensure!(matches!(err, CapabilityError::WrongOwner { .. }), "{err:?}");
    Ok(())
}

/// Lock the EIP-712 type hash to the exact `PaymentPool.CAPABILITY_TYPEHASH`
/// wording. If this breaks, the contract typehash or the `sol!` canonical
/// encoding drifted — a coordinated update with the Solidity contract.
#[test]
fn capability_type_hash_matches_adr_003() -> anyhow::Result<()> {
    let canonical: &[u8] =
        b"Capability(address signer,uint256 spendingCap,bytes32 poolId,uint64 expiry)";
    let expected = keccak256(canonical);
    let actual = CapabilitySol::eip712_type_hash(&sample_capability().to_sol());
    anyhow::ensure!(
        actual == expected,
        "capability type hash drifted: actual={actual} expected={expected}"
    );
    Ok(())
}

/// Fixed-vector regression: a fixed capability under a fixed domain has a
/// known EIP-712 digest, and a deterministic key signs it to a signature that
/// recovers the owner. A Rust-side digest drift fails the pinned digest
/// before the contract rejects the signature.
#[test]
fn fixed_vector_recovers_expected_owner() -> anyhow::Result<()> {
    let pk_hex = "1111111111111111111111111111111111111111111111111111111111111111";
    let owner: PrivateKeySigner = pk_hex
        .parse()
        .map_err(|e| anyhow::anyhow!("parse test key: {e}"))?;
    let address = owner.address();
    assert_eq!(
        sample_capability().signing_hash(&sample_domain()),
        alloy::primitives::b256!(
            "bf282eeb39df6de4a401d1e0d6d7fce7f3b3c75e26d510b7811c68a2357d8af2"
        )
    );
    let signed = sample_capability().sign(&owner, &sample_domain())?;
    let recovered = signed.recover_owner(&sample_domain())?;
    anyhow::ensure!(
        recovered == address,
        "recovered {recovered}, expected {address}"
    );
    Ok(())
}

/// A capability and a voucher over overlapping fields must produce
/// *different* digests — the distinct type-string is what stops one
/// standing in for the other.
#[test]
fn capability_digest_differs_from_voucher_digest() -> anyhow::Result<()> {
    use crate::voucher::Voucher;
    let domain = sample_domain();
    let cap = sample_capability();
    let voucher = Voucher {
        pool_id: cap.pool_id,
        signer: cap.signer,
        provider: address!("00000000000000000000000000000000000000b2"),
        amount: U256::from(cap.spending_cap),
        bytes_delivered: U256::from(1u64),
        chain_root: B256::ZERO,
        chunk_price: U256::ZERO,
    };
    anyhow::ensure!(
        cap.signing_hash(&domain) != voucher.signing_hash(&domain),
        "capability and voucher digests must differ (distinct typehash)"
    );
    Ok(())
}
