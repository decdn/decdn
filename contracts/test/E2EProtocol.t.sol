// SPDX-License-Identifier: MIT
pragma solidity 0.8.28;

import { Test } from "forge-std/Test.sol";
import { Vm } from "forge-std/Vm.sol";
import { ERC20 } from "@openzeppelin/contracts/token/ERC20/ERC20.sol";

import { BaseProtocolDeploy } from "../script/BaseProtocolDeploy.s.sol";
import { PaymentPool } from "../src/PaymentPool.sol";
import { PaymentPoolBase } from "../src/PaymentPoolBase.sol";
import { IMessageTransmitterV2, ITokenMessengerV2 } from "../src/interfaces/ICctpV2.sol";
import { LoopbackCctp } from "../testnet/LoopbackCctp.sol";
import { MockEd25519Verifier } from "./mocks/MockEd25519Verifier.sol";

contract E2EUSDC is ERC20 {
    constructor() ERC20("USDC", "USDC") {
        _mint(msg.sender, 1_000_000_000e6);
    }

    function decimals() public pure override returns (uint8) {
        return 6;
    }
}

/// @title E2EProtocolTest — full-lifecycle integration over the deployed,
///        governance-handed-off contract surface (ADR 003 § PaymentPool):
///        open a pool → a signer redeems a voucher against a node, self-
///        registering its owner-signed capability on first redemption →
///        sweep the protocol share through CCTP → `CctpSweepReceiver` deposits
///        it into `FeeRouter` → the whole fee to the fee recipient, and
///        served-bytes credit for an operator participating in the epoch.
/// @dev   Runs the real `_runFullDeploy` pipeline (mock ed25519 verifier +
///        mock USDC) with `LoopbackCctp` as the governance chain's CCTP, and a
///        `PaymentPool` on the same chain that sweeps into the deployed
///        receiver. The operator joins `OperatorRegistry` the real way: a TOKEN
///        deposit plus a node registration, effective from the next epoch. The
///        capability + voucher EIP-712 signing mirrors the helpers in
///        `PaymentPool.t.sol`.
contract E2EProtocolTest is Test, BaseProtocolDeploy {
    Deployment internal d;
    DeployConfig internal cfg;
    E2EUSDC internal usdc;
    LoopbackCctp internal cctp;
    PaymentPool internal pool;

    uint256 internal constant OWNER_PK = 0xC11E27;
    uint256 internal constant SIGNER_PK = 0x519E7;
    address internal owner;
    address internal signer;
    address internal operator = address(0x0FE1);
    address internal emergencyMultisig = address(0xC0DE);
    address internal tokenHolder = address(0x70);

    /// @dev k = 1e-9: with the 1B genesis supply, 1 TOKEN per Mbps per epoch,
    ///      so the 100 Mbps floor seat burns 100 TOKEN an epoch.
    uint256 internal constant LAUNCH_K = 1e9;
    address internal constant FEE_RECIPIENT = address(0xFEE);
    uint256 internal constant SEAT_PER_EPOCH = 100e18;
    uint256 internal constant OPERATOR_BPS = 9000;
    uint64 internal constant DEPOSIT = 1000e6;
    uint64 internal constant SPENDING_CAP = 800e6;
    uint64 internal constant SETTLE_AMOUNT = 800e6;
    uint64 internal constant SETTLE_BYTES = 80_000_000;

    bytes32 internal constant CAPABILITY_TYPEHASH =
        keccak256("Capability(address signer,uint256 spendingCap,bytes32 poolId,uint64 expiry)");
    bytes32 internal constant VOUCHER_TYPEHASH = keccak256(
        "Voucher(bytes32 poolId,address signer,address provider,uint256 amount,uint256 bytesDelivered,bytes32 chainRoot,uint256 chunkPrice)"
    );

    function setUp() public {
        owner = vm.addr(OWNER_PK);
        signer = vm.addr(SIGNER_PK);

        // A live chain is never in epoch 0; deploy where one would.
        vm.warp(1_000_000);

        usdc = new E2EUSDC();
        cctp = new LoopbackCctp(0);
        cfg = DeployConfig({
            usdc: usdc,
            ed25519Verifier: new MockEd25519Verifier(),
            deployer: address(this),
            emergencyMultisig: emergencyMultisig,
            initialTokenHolder: tokenHolder,
            betaToken: false,
            feeRecipient: FEE_RECIPIENT,
            initialVetter: address(0),
            timelockDelay: 48 hours,
            // Direct-to-Timelock handoff; the ADR 009 bootstrap phase is opt-in.
            bootstrapMultisig: address(0),
            launchK: LAUNCH_K,
            multiaddrUpdateCooldown: 0,
            maxMultiaddrSize: 1024,
            currentTermsHash: keccak256("decdn operator terms v1"),
            feeRouterEpochLength: 7 days,
            feeRouterWindowEpochs: 13,
            feeRouterDeliveryFloor: 1,
            cctpMessageTransmitter: IMessageTransmitterV2(address(cctp)),
            cctpTokenMessenger: address(cctp)
        });
        d = _runFullDeploy(cfg);

        pool = new PaymentPool({
            usdc_: usdc,
            tokenMessenger_: ITokenMessengerV2(address(cctp)),
            sweepRecipient_: address(d.sweepReceiver),
            sweepDomain_: 0,
            disputeWindow_: 48 hours,
            operatorBps_: OPERATOR_BPS,
            minDeposit_: 0,
            pauser_: emergencyMultisig
        });
        // Governance lists the pool so its sweeps earn weight.
        vm.prank(address(d.timelock));
        d.router.setKnownPool(address(d.sweepReceiver), 0, address(pool), true);

        // Fund the pool owner with the USDC it will deposit.
        usdc.transfer(owner, 10_000e6);
        vm.prank(owner);
        usdc.approve(address(pool), type(uint256).max);
    }

    // -----------------------------------------------------------------
    // Full redemption lifecycle
    // -----------------------------------------------------------------

    uint256 internal constant OPERATOR_SHARE = uint256(SETTLE_AMOUNT) * OPERATOR_BPS / 10_000;
    uint256 internal constant PROTOCOL_SHARE = SETTLE_AMOUNT - OPERATOR_SHARE;

    /// @notice A participating operator: the pool pays its share at
    ///         redemption, the sweep carries the fee to the recipient whole,
    ///         and the operator's served bytes are credited for the epoch.
    function test_e2e_openPoolRedeemSweepSettlesThroughFeeRouter() public {
        _join(operator, 10 * SEAT_PER_EPOCH);
        _warpToNextEpoch();
        assertTrue(d.operatorRegistry.isParticipating(operator, _epoch()), "operator participates");

        bytes32 poolId = _redeemAndCheckPending();
        _sweep();

        assertEq(usdc.balanceOf(operator), OPERATOR_SHARE, "operator keeps only its pool share");
        assertEq(usdc.balanceOf(FEE_RECIPIENT), PROTOCOL_SHARE, "whole fee to the recipient");
        assertEq(usdc.balanceOf(address(d.router)), 0, "router holds nothing");
        assertEq(usdc.balanceOf(address(d.sweepReceiver)), 0, "receiver holds nothing");

        uint64 epoch = _epoch();
        assertEq(d.router.bytesPerEpoch(operator, epoch), SETTLE_BYTES, "served bytes credited");
        assertEq(d.router.totalBytesPerEpoch(epoch), SETTLE_BYTES, "network total credited");

        // Watermark + authorization advanced.
        PaymentPoolBase.Lane memory lane = pool.getWatermark(poolId, signer, operator);
        assertEq(lane.amount, SETTLE_AMOUNT, "watermark cumulative advanced");
        assertEq(lane.bytesDelivered, SETTLE_BYTES, "watermark bytes advanced");
    }

    /// @notice An operator that never joined the registry is paid in the
    ///         pool like any other, and its fee still reaches the recipient,
    ///         but it earns no vote bytes.
    function test_e2e_nonParticipatingOperatorEarnsNoCredit() public {
        _redeemAndCheckPending();
        _sweep();
        _assertFeePaidWithoutCredit();
    }

    /// @notice Joining takes effect from the next epoch, so bytes swept in
    ///         the joining epoch earn no credit.
    function test_e2e_operatorBeforeItsFirstEpochEarnsNoCredit() public {
        _join(operator, 10 * SEAT_PER_EPOCH);
        assertTrue(d.operatorRegistry.isRegistered(operator), "registered");
        assertFalse(d.operatorRegistry.isParticipating(operator, _epoch()), "joins next epoch");

        _redeemAndCheckPending();
        _sweep();
        _assertFeePaidWithoutCredit();
    }

    /// @notice A deposit that covers one and a half epochs at the floor seat
    ///         pays for the first epoch only; from the second the operator has
    ///         lapsed and earns no credit, while its fee still reaches the
    ///         recipient.
    function test_e2e_lapsedOperatorEarnsNoCredit() public {
        _join(operator, SEAT_PER_EPOCH * 3 / 2);
        _warpToNextEpoch();
        assertTrue(d.operatorRegistry.isParticipating(operator, _epoch()), "first epoch paid");
        _warpToNextEpoch();
        assertFalse(d.operatorRegistry.isParticipating(operator, _epoch()), "lapsed in the second epoch");

        _redeemAndCheckPending();
        _sweep();
        _assertFeePaidWithoutCredit();
    }

    /// @notice A participating operator whose pool governance delists is
    ///         still paid in the pool, and its fee still reaches the
    ///         recipient through the real receiver, but it earns no vote bytes.
    function test_e2e_delistedPoolEarnsNoCredit() public {
        _join(operator, 10 * SEAT_PER_EPOCH);
        _warpToNextEpoch();
        assertTrue(d.operatorRegistry.isParticipating(operator, _epoch()), "operator participates");
        vm.prank(address(d.timelock));
        d.router.setKnownPool(address(d.sweepReceiver), 0, address(pool), false);

        _redeemAndCheckPending();
        _sweep();
        _assertFeePaidWithoutCredit();
    }

    function _assertFeePaidWithoutCredit() internal view {
        assertEq(usdc.balanceOf(operator), OPERATOR_SHARE, "operator keeps only its pool share");
        assertEq(usdc.balanceOf(FEE_RECIPIENT), PROTOCOL_SHARE, "whole fee to the recipient");
        assertEq(usdc.balanceOf(address(d.router)), 0, "router holds nothing");
        uint64 epoch = _epoch();
        assertEq(d.router.bytesPerEpoch(operator, epoch), 0, "no served-bytes credit");
        assertEq(d.router.totalBytesPerEpoch(epoch), 0, "no network credit");
    }

    // -----------------------------------------------------------------
    // Helpers
    // -----------------------------------------------------------------

    function _epoch() internal view returns (uint64) {
        return uint64(block.timestamp / cfg.feeRouterEpochLength);
    }

    function _warpToNextEpoch() internal {
        vm.warp((uint256(_epoch()) + 1) * cfg.feeRouterEpochLength);
    }

    /// @dev `op` deposits `amount` TOKEN and registers its node. A deposit
    ///      that covers one epoch at the floor seat joins from the next epoch.
    function _join(address op, uint256 amount) internal {
        vm.prank(tokenHolder);
        assertTrue(d.token.transfer(op, amount), "TOKEN to operator");
        vm.startPrank(op);
        assertTrue(d.token.approve(address(d.operatorRegistry), amount), "approve registry");
        d.operatorRegistry.fund(op, amount);
        d.operatorRegistry
            .registerNode(bytes32(uint256(uint160(op))), "", "", d.operatorRegistry.currentTermsHash(), "");
        vm.stopPrank();
    }

    /// @dev Open a pool, redeem one voucher, and check the split the pool
    ///      applies at redemption.
    function _redeemAndCheckPending() internal returns (bytes32 poolId) {
        vm.prank(owner);
        poolId = pool.openPool(DEPOSIT);
        _redeem(poolId);

        assertEq(usdc.balanceOf(operator), OPERATOR_SHARE, "same-transaction operator share");
        (uint256 pendingBytes, uint256 pendingUsdc) = pool.pending(operator);
        assertEq(pendingUsdc, PROTOCOL_SHARE, "protocol share pending");
        assertEq(pendingBytes, SETTLE_BYTES, "served bytes pending");
    }

    /// @dev Sweep `operator`'s pending share through CCTP and deliver it to
    ///      the receiver, which deposits it into the router.
    function _sweep() internal {
        vm.recordLogs();
        address[] memory operators = new address[](1);
        operators[0] = operator;
        pool.sweep(operators);
        d.sweepReceiver.receiveSweep(_lastCctpMessage(), hex"01");
    }

    /// @dev `operator` redeems one sealed voucher for `SETTLE_AMOUNT` against
    ///      `poolId`, registering the signer's capability in the same batch.
    function _redeem(bytes32 poolId) internal {
        uint64 expiry = uint64(block.timestamp + 365 days);
        PaymentPoolBase.CapabilityReg[] memory caps = new PaymentPoolBase.CapabilityReg[](1);
        (bytes32 cr, bytes32 cvs) = _capabilitySig(poolId, signer, SPENDING_CAP, expiry, OWNER_PK);
        caps[0] = PaymentPoolBase.CapabilityReg({
            signer: signer, spendingCap: SPENDING_CAP, expiry: expiry, r: cr, vs: cvs
        });
        (bytes32 vr, bytes32 vvs) = _voucherSig(poolId, signer, operator, SETTLE_AMOUNT, SETTLE_BYTES, SIGNER_PK);
        PaymentPoolBase.LaneVoucher[] memory vouchers = new PaymentPoolBase.LaneVoucher[](1);
        vouchers[0] = PaymentPoolBase.LaneVoucher({
            signer: signer,
            cumulative: SETTLE_AMOUNT,
            bytesDelivered: SETTLE_BYTES,
            r: vr,
            vs: vvs,
            chainRoot: bytes32(0),
            preimage: bytes32(0),
            chainMeter: 0
        });
        PaymentPoolBase.PoolBatch[] memory batches = new PaymentPoolBase.PoolBatch[](1);
        batches[0] = PaymentPoolBase.PoolBatch({ poolId: poolId, capabilities: caps, vouchers: vouchers });

        PaymentPoolBase.LaneSettled[] memory expected = new PaymentPoolBase.LaneSettled[](1);
        expected[0] =
            PaymentPoolBase.LaneSettled({ signer: signer, newPaidCumulative: SETTLE_AMOUNT, bytesPaid: SETTLE_BYTES });

        vm.expectEmit(true, true, true, true, address(pool));
        emit PoolRedeemed(poolId, operator, expected);

        vm.prank(operator);
        pool.redeemMany(batches);
    }

    /// @dev The burn message of the last `LoopbackCctp.MessageSent` in the
    ///      recorded logs.
    function _lastCctpMessage() internal view returns (bytes memory) {
        Vm.Log[] memory logs = vm.getRecordedLogs();
        bytes32 sig = keccak256("MessageSent(bytes)");
        for (uint256 i = logs.length; i > 0; i--) {
            if (logs[i - 1].emitter == address(cctp) && logs[i - 1].topics[0] == sig) {
                return abi.decode(logs[i - 1].data, (bytes));
            }
        }
        revert("no MessageSent");
    }

    function _domainSeparator(address verifyingContract) internal view returns (bytes32) {
        return keccak256(
            abi.encode(
                keccak256("EIP712Domain(string name,string version,uint256 chainId,address verifyingContract)"),
                keccak256(bytes("PaymentPool")),
                keccak256(bytes("1")),
                block.chainid,
                verifyingContract
            )
        );
    }

    /// @dev A capability signature as the EIP-2098 compact pair `(r, vs)`.
    function _capabilitySig(bytes32 poolId, address signer_, uint64 spendingCap, uint64 expiry, uint256 pk)
        internal
        view
        returns (bytes32 r, bytes32 vs)
    {
        bytes32 structHash = keccak256(abi.encode(CAPABILITY_TYPEHASH, signer_, spendingCap, poolId, expiry));
        bytes32 digest = keccak256(abi.encodePacked("\x19\x01", _domainSeparator(address(pool)), structHash));
        (uint8 v, bytes32 rr, bytes32 s) = vm.sign(pk, digest);
        return (rr, bytes32(uint256(s) | (uint256(v - 27) << 255)));
    }

    /// @dev The EIP-2098 compact pair the contract takes: `vs` is `s` with the
    ///      recovery bit folded into its top bit.
    function _voucherSig(
        bytes32 poolId,
        address signer_,
        address provider_,
        uint64 amount,
        uint64 bytesDelivered,
        uint256 pk
    ) internal view returns (bytes32, bytes32) {
        // The cooperative close: a sealed voucher (zero root, zero price)
        // settling exactly `amount`, which is the shape a finalized delivery
        // actually redeems (ADR 003 §The chain walk is fallback-only).
        bytes32 structHash = keccak256(
            abi.encode(VOUCHER_TYPEHASH, poolId, signer_, provider_, amount, bytesDelivered, bytes32(0), uint256(0))
        );
        bytes32 digest = keccak256(abi.encodePacked("\x19\x01", _domainSeparator(address(pool)), structHash));
        (uint8 v, bytes32 r, bytes32 sv) = vm.sign(pk, digest);
        return (r, bytes32(uint256(sv) | (uint256(v - 27) << 255)));
    }

    /// @dev Mirrors `PaymentPoolBase.PoolRedeemed` for `vm.expectEmit`.
    event PoolRedeemed(bytes32 indexed poolId, address indexed provider, PaymentPoolBase.LaneSettled[] lanes);
}
