// SPDX-License-Identifier: MIT
pragma solidity 0.8.28;

import { Test } from "forge-std/Test.sol";

import { CapacityBond } from "../src/CapacityBond.sol";
import { Ed25519Verifier } from "../src/Ed25519Verifier.sol";
import { Token } from "../src/Token.sol";

/// @title CapacityBondRegionE2ETest
/// @notice End-to-end ADR 030 `updateRegion` coverage (#689): a node is
///         registered through the *production* {Ed25519Verifier} with a real
///         ed25519 ownership signature (not the mock used by
///         `CapacityBondTest`), then the region update and replay protection
///         are exercised.
/// @dev    The ed25519 signature is produced by `test/ed25519-vectors`
///         (ed25519-dalek 2.2.0) over the exact `registerNode` ownership digest
///         `keccak256(nodeId ‖ operator ‖ chainId ‖ registrationNonce)` and
///         pasted verbatim below — see that crate's README to regenerate. The
///         operator is Foundry's default account #0; `setUp` asserts the
///         key/address and chain id match the generated vector so any drift
///         fails loudly.
contract CapacityBondRegionE2ETest is Test {
    Token internal token;
    Ed25519Verifier internal verifier;
    CapacityBond internal bond;

    address internal admin = address(0xA11CE);

    uint256 internal constant MIN_BOND = 50_000e18;

    // ===================================================================
    // AUTO-GENERATED — do not edit by hand.
    // Source: contracts/test/ed25519-vectors  (cargo run -- --write)
    // Reference: ed25519-dalek 3.0.0 / curve25519-dalek 5.0.0
    // ===================================================================

    // -- registerNode ownership vector (CapacityBondRegionE2E.t.sol) --
    // nodeId = ed25519 public key; chainId pinned to Foundry default 31337.
    bytes32 internal constant REG_NODE_ID = 0xd04ab232742bb4ab3a1368bd4615e4e6d0224ab71a016baf8520a332c9778737;
    address internal constant REG_OPERATOR = 0xf39Fd6e51aad88F6F4ce6aB8827279cffFb92266;
    uint256 internal constant REG_OP_PK = 0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80;
    uint256 internal constant REG_CHAIN_ID = 31_337;
    // Real ed25519 signature over the digest above; never hand-edit.
    // Regenerate with `cargo run -- --write` (see README) — a tweaked value
    // fails verify_strict, so registerNode would revert InvalidEd25519Signature.
    bytes internal constant REG_ED25519_SIG =
        hex"2d1b1805fe880782cc1b60bc49f7d1e27445870c01e1de195980970a65f4e0c7fa9ea30347bb876c4b1ce64174fd8d6a2b90520d7ed4dea12d805d401ea5e405";

    // ===================================================================
    // END AUTO-GENERATED
    // ===================================================================

    // ADR 019 § Terms Acceptance — non-zero genesis terms hash (CapacityBond
    // rejects the zero sentinel). Not part of the auto-generated ed25519 vector:
    // the ownership digest is keccak256(nodeId ‖ operator ‖ chainId ‖ nonce), so
    // termsHash never feeds `REG_ED25519_SIG`.
    bytes32 internal constant REG_TERMS_HASH = keccak256("decdn operator terms v1");

    function setUp() public {
        // The ed25519 digest commits to block.chainid; pin it to the value the
        // vector was generated against so a Foundry default change can't silently
        // invalidate the signature.
        vm.chainId(REG_CHAIN_ID);
        assertEq(block.chainid, REG_CHAIN_ID, "chain id must match the generated vector");
        assertEq(vm.addr(REG_OP_PK), REG_OPERATOR, "operator key/address must match the generated vector");

        // A non-zero base timestamp keeps any epoch math comfortably away from 0.
        vm.warp(1_000_000);

        token = new Token(admin);
        verifier = new Ed25519Verifier();
        bond = new CapacityBond({
            token_: token,
            ed25519Verifier_: verifier,
            admin: admin,
            minBond_: MIN_BOND,
            multiaddrUpdateCooldown_: 0,
            maxMultiaddrSize_: 1024,
            currentTermsHash_: REG_TERMS_HASH
        });

        vm.prank(admin);
        token.transfer(REG_OPERATOR, 200_000e18);
        vm.prank(REG_OPERATOR);
        token.approve(address(bond), type(uint256).max);
    }

    // ----------------------------------------------------------------------
    // keygen → signed registerNode (real verifier)
    // ----------------------------------------------------------------------

    /// @notice The generated ed25519 vector verifies through the production
    ///         {Ed25519Verifier}: a real signed registration succeeds and the
    ///         node becomes active. Proves the off-chain signing harness and the
    ///         on-chain verifier agree on the `registerNode` ownership digest.
    function test_registerNode_realEd25519Signature_succeeds() public {
        _bondAndRegister();

        assertTrue(bond.isActive(REG_OPERATOR));
        assertTrue(bond.isActiveNode(REG_NODE_ID));
        assertEq(bond.getNodeByAddress(REG_OPERATOR).regionHint, "us-east");
    }

    /// @notice A corrupted ed25519 signature is rejected by the real verifier —
    ///         the negative control proving the verifier is genuinely in the
    ///         registration path and not rubber-stamping any 64-byte blob.
    function test_registerNode_corruptEd25519Signature_reverts() public {
        vm.prank(REG_OPERATOR);
        bond.bond(MIN_BOND);

        // Flip one byte of the otherwise-valid signature.
        bytes memory badSig = bytes.concat(REG_ED25519_SIG);
        badSig[0] = bytes1(uint8(badSig[0]) ^ 0xff);

        vm.prank(REG_OPERATOR);
        vm.expectRevert(CapacityBond.InvalidEd25519Signature.selector);
        bond.registerNode(REG_NODE_ID, hex"", "us-east", REG_TERMS_HASH, badSig);
    }

    // ----------------------------------------------------------------------
    // updateRegion — event and stored hint
    // ----------------------------------------------------------------------

    /// @notice ADR 030 § Node Region Self-Attestation over a real registration:
    ///         `updateRegion` writes the new hint into `NodeInfo.regionHint` and
    ///         emits `RegionUpdated(nodeId, old, new)`.
    function test_updateRegion_storesHintAndEmits() public {
        _bondAndRegister();

        vm.expectEmit(true, false, false, true, address(bond));
        emit CapacityBond.RegionUpdated(REG_NODE_ID, "us-east", "eu-west");
        vm.prank(REG_OPERATOR);
        bond.updateRegion("eu-west");
        assertEq(bond.getNodeByAddress(REG_OPERATOR).regionHint, "eu-west");
    }

    // ----------------------------------------------------------------------
    // Replay protection
    // ----------------------------------------------------------------------

    /// @notice The ed25519 ownership signature is bound to
    ///         `registrationNonce[nodeId]`, so it cannot be replayed once the
    ///         nonce advances. `deregisterNode` increments the nonce, so
    ///         replaying the original signature in a fresh registration reverts
    ///         `InvalidEd25519Signature`.
    function test_registerNode_replayAfterNonceBump_reverts() public {
        _bondAndRegister();

        vm.prank(REG_OPERATOR);
        bond.deregisterNode();
        assertEq(bond.registrationNonce(REG_NODE_ID), 1);
        assertFalse(bond.isActive(REG_OPERATOR));

        // The ed25519 signature is replayed verbatim and is now stale (it was
        // signed over registration nonce 0).
        vm.prank(REG_OPERATOR);
        vm.expectRevert(CapacityBond.InvalidEd25519Signature.selector);
        bond.registerNode(REG_NODE_ID, hex"", "us-east", REG_TERMS_HASH, REG_ED25519_SIG);
    }

    // ----------------------------------------------------------------------
    // Helpers
    // ----------------------------------------------------------------------

    /// @dev Bond the minimum and register `REG_NODE_ID` with the generated
    ///      ed25519 ownership signature.
    function _bondAndRegister() internal {
        vm.prank(REG_OPERATOR);
        bond.bond(MIN_BOND);
        vm.prank(REG_OPERATOR);
        bond.registerNode(REG_NODE_ID, hex"", "us-east", REG_TERMS_HASH, REG_ED25519_SIG);
    }
}
