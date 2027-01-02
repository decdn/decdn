// SPDX-License-Identifier: MIT
pragma solidity 0.8.28;

import { Test } from "forge-std/Test.sol";
import { Pausable } from "@openzeppelin/contracts/utils/Pausable.sol";

import { PaymentPool } from "../src/PaymentPool.sol";
import { PaymentPoolBase } from "../src/PaymentPoolBase.sol";
import { SunsettingPausable } from "../src/SunsettingPausable.sol";
import { FeeRouter } from "../src/FeeRouter.sol";
import { ITokenMessengerV2 } from "../src/interfaces/ICctpV2.sol";
import { MintableUSDC } from "./mocks/MintableUSDC.sol";
import { CctpMessage, MockMessageTransmitterV2, MockTokenMessengerV2 } from "./mocks/MockCctp.sol";

/// @notice The payment-chain side of the split: the operator share paid at
///         redemption, the fee total, `sweep`, and the immutable pause.
contract PaymentPoolSweepTest is Test {
    uint32 internal constant SRC = 3;
    uint32 internal constant DST = 0;
    uint64 internal constant EPOCH = 7 days;
    uint256 internal constant OPERATOR_BPS = 6000;
    uint64 internal constant DEPOSIT = 1000e6;
    uint256 internal constant MIN_SWEEP = 25e6;

    uint256 internal constant OWNER_PK = 0xC11E27;
    uint256 internal constant SIGNER_PK = 0x519E7;
    bytes32 internal constant CAPABILITY_TYPEHASH =
        keccak256("Capability(address signer,uint256 spendingCap,bytes32 poolId,uint64 expiry)");
    bytes32 internal constant VOUCHER_TYPEHASH =
        keccak256("Voucher(bytes32 poolId,address provider,uint256 amount,bytes32 chainRoot,uint256 chunkPrice)");

    MintableUSDC internal srcUsdc;
    MintableUSDC internal dstUsdc;
    MockTokenMessengerV2 internal srcMessenger;
    MockTokenMessengerV2 internal dstMessenger;
    MockMessageTransmitterV2 internal transmitter;
    FeeRouter internal router;
    PaymentPool internal pool;

    address internal owner;
    address internal signer;
    address internal operator = address(0xB0B);
    address internal pauser = address(0xDEAD);
    address internal stranger = address(0x5747A);
    address internal feeRecipient = address(0xD7);
    uint64 internal expiry;

    event SweepSent(uint256 amount, uint256 maxFee);

    function setUp() public {
        vm.warp(EPOCH + 1);
        owner = vm.addr(OWNER_PK);
        signer = vm.addr(SIGNER_PK);
        expiry = uint64(block.timestamp + 365 days);

        srcUsdc = new MintableUSDC();
        dstUsdc = new MintableUSDC();
        srcMessenger = new MockTokenMessengerV2(SRC);
        dstMessenger = new MockTokenMessengerV2(DST);
        transmitter = new MockMessageTransmitterV2(DST);
        dstMessenger.setTransmitter(address(transmitter));
        dstMessenger.setRemote(SRC, address(srcMessenger));
        dstMessenger.setLocalToken(CctpMessage.toBytes32(address(srcUsdc)), dstUsdc);
        srcMessenger.setRemote(DST, address(dstMessenger));

        router = new FeeRouter(dstUsdc, feeRecipient, address(this));
        pool = _deploy(srcMessenger, address(router), OPERATOR_BPS, MIN_SWEEP, pauser);

        srcUsdc.mint(owner, 100_000e6);
        vm.prank(owner);
        srcUsdc.approve(address(pool), type(uint256).max);
    }

    function _deploy(ITokenMessengerV2 messenger, address recipient, uint256 bps, uint256 minSweep, address pauser_)
        internal
        returns (PaymentPool)
    {
        return new PaymentPool({
            usdc_: srcUsdc,
            tokenMessenger_: messenger,
            sweepRecipient_: recipient,
            sweepDomain_: DST,
            disputeWindow_: 48 hours,
            operatorBps_: bps,
            minDeposit_: 0,
            minSweep_: minSweep,
            pauser_: pauser_
        });
    }

    // -----------------------------------------------------------------
    // Signing
    // -----------------------------------------------------------------

    function _digest(bytes32 structHash) internal view returns (bytes32) {
        bytes32 domainSeparator = keccak256(
            abi.encode(
                keccak256("EIP712Domain(string name,string version,uint256 chainId,address verifyingContract)"),
                keccak256(bytes("PaymentPool")),
                keccak256(bytes("1")),
                block.chainid,
                address(pool)
            )
        );
        return keccak256(abi.encodePacked("\x19\x01", domainSeparator, structHash));
    }

    function _open() internal returns (bytes32 poolId) {
        vm.prank(owner);
        poolId = pool.openPool(DEPOSIT);
    }

    /// @dev One-lane redemption by `payee` of a voucher at `amount` cumulative,
    ///      registering the signer on first use.
    function _redeem(bytes32 poolId, address payee, uint64 amount) internal returns (uint256 paid) {
        PaymentPoolBase.CapabilityReg[] memory caps = new PaymentPoolBase.CapabilityReg[](1);
        {
            bytes32 capHash = keccak256(abi.encode(CAPABILITY_TYPEHASH, signer, uint64(500e6), poolId, expiry));
            (uint8 cv, bytes32 cr, bytes32 cs) = vm.sign(OWNER_PK, _digest(capHash));
            caps[0] = PaymentPoolBase.CapabilityReg({
                terms: (uint256(500e6) << 64) | expiry, r: cr, vs: bytes32(uint256(cs) | (uint256(cv - 27) << 255))
            });
        }
        PaymentPoolBase.LaneVoucher[] memory v = new PaymentPoolBase.LaneVoucher[](1);
        {
            bytes32 vHash = keccak256(abi.encode(VOUCHER_TYPEHASH, poolId, payee, amount, bytes32(0), uint256(0)));
            (uint8 vv, bytes32 vr, bytes32 vs) = vm.sign(SIGNER_PK, _digest(vHash));
            v[0] = PaymentPoolBase.LaneVoucher({
                claim: uint256(amount) << 72,
                r: vr,
                vs: bytes32(uint256(vs) | (uint256(vv - 27) << 255)),
                preimage: bytes32(0)
            });
        }
        PaymentPoolBase.PoolBatch[] memory batches = new PaymentPoolBase.PoolBatch[](1);
        batches[0] = PaymentPoolBase.PoolBatch({ poolId: poolId, capabilities: caps, vouchers: v });
        vm.prank(payee);
        return pool.redeemMany(batches);
    }

    /// @dev One 32-byte word of the last burn message.
    function _word(uint256 offset) internal view returns (bytes32) {
        return bytes32(_slice(srcMessenger.lastMessage(), offset, 32));
    }

    // -----------------------------------------------------------------
    // Constructor
    // -----------------------------------------------------------------

    function test_constructor_rejectsZeroAddresses() public {
        vm.expectRevert(PaymentPoolBase.ZeroAddress.selector);
        _deploy(ITokenMessengerV2(address(0)), address(router), OPERATOR_BPS, MIN_SWEEP, pauser);
        vm.expectRevert(PaymentPoolBase.ZeroAddress.selector);
        _deploy(srcMessenger, address(0), OPERATOR_BPS, MIN_SWEEP, pauser);
        vm.expectRevert(PaymentPoolBase.ZeroAddress.selector);
        _deploy(srcMessenger, address(router), OPERATOR_BPS, MIN_SWEEP, address(0));
    }

    function test_constructor_rejectsOperatorBpsAboveWhole() public {
        vm.expectRevert(abi.encodeWithSelector(PaymentPoolBase.OperatorBpsAboveWhole.selector, uint256(10_001)));
        _deploy(srcMessenger, address(router), 10_001, MIN_SWEEP, pauser);
    }

    function test_constructor_rejectsZeroMinSweep() public {
        vm.expectRevert(PaymentPoolBase.ZeroMinSweep.selector);
        _deploy(srcMessenger, address(router), OPERATOR_BPS, 0, pauser);
    }

    function test_constructor_storesMinSweep() public view {
        assertEq(pool.MIN_SWEEP(), MIN_SWEEP);
    }

    // -----------------------------------------------------------------
    // Redemption payout
    // -----------------------------------------------------------------

    function test_redeem_paysOperatorShareAndAccruesTheRest() public {
        bytes32 id = _open();
        uint256 paid = _redeem(id, operator, 100e6);
        assertEq(paid, 100e6);
        assertEq(srcUsdc.balanceOf(operator), 60e6, "operatorBps same-tx");
        assertEq(pool.unsweptFees(), 40e6, "protocol share in the fee total");
        assertEq(srcUsdc.balanceOf(address(pool)), DEPOSIT - 60e6, "pool keeps deposit minus payout");
    }

    /// Any address can be a payee: the pool reads no operator registry.
    function test_redeem_needsNoRegistration() public {
        bytes32 id = _open();
        _redeem(id, stranger, 10e6);
        assertEq(srcUsdc.balanceOf(stranger), 6e6);
    }

    function test_redeem_feesOfEveryOperatorShareOneTotal() public {
        bytes32 id = _open();
        _redeem(id, operator, 10e6);
        _redeem(id, operator, 30e6);
        assertEq(pool.unsweptFees(), 12e6);
        _redeem(id, stranger, 50e6);
        assertEq(pool.unsweptFees(), 32e6);
    }

    function test_redeem_operatorBpsWholeLeavesNoFee() public {
        pool = _deploy(srcMessenger, address(router), 10_000, MIN_SWEEP, pauser);
        vm.prank(owner);
        srcUsdc.approve(address(pool), type(uint256).max);
        bytes32 id = _open();
        _redeem(id, operator, 10e6);
        assertEq(pool.unsweptFees(), 0);
        assertEq(srcUsdc.balanceOf(operator), 10e6);
    }

    // -----------------------------------------------------------------
    // Sweep
    // -----------------------------------------------------------------

    /// One unit below the minimum reverts and keeps the total. The next unit of
    /// fee makes it sweep.
    function test_sweep_needsExactlyTheMinimum() public {
        bytes32 id = _open();
        _redeem(id, operator, 62_499_997);
        assertEq(pool.unsweptFees(), MIN_SWEEP - 1);
        vm.expectRevert(abi.encodeWithSelector(PaymentPoolBase.BelowMinSweep.selector, MIN_SWEEP - 1, MIN_SWEEP));
        pool.sweep();
        assertEq(pool.unsweptFees(), MIN_SWEEP - 1, "fee total kept");

        _redeem(id, operator, 62_499_998);
        assertEq(pool.unsweptFees(), MIN_SWEEP);
        pool.sweep();
        assertEq(pool.unsweptFees(), 0);
        assertEq(uint256(_word(148 + 68)), MIN_SWEEP, "amount");
    }

    /// An account outside the protocol pays what a remainder lacks: it opens a
    /// pool, redeems its own voucher and sweeps. It gets the operator share
    /// back, so the service fee it adds is its whole cost.
    function test_sweep_anyAccountCanRaiseARemainderToTheMinimum() public {
        _redeem(_open(), operator, 50e6);
        assertEq(pool.unsweptFees(), 20e6, "a remainder below the minimum");

        uint256 before = srcUsdc.balanceOf(owner);
        vm.prank(owner);
        bytes32 own = pool.openPool(12_500_000);
        _redeem(own, owner, 12_500_000);
        assertEq(before - srcUsdc.balanceOf(owner), 5e6, "the cost is the missing fee");

        vm.prank(owner);
        pool.sweep();
        assertEq(pool.unsweptFees(), 0);
        assertEq(uint256(_word(148 + 68)), MIN_SWEEP, "the remainder left with it");
    }

    function test_sweep_revertsWithNoFees() public {
        _open();
        vm.expectRevert(abi.encodeWithSelector(PaymentPoolBase.BelowMinSweep.selector, 0, MIN_SWEEP));
        pool.sweep();
    }

    /// Any caller burns the whole total of every operator to the router, with no
    /// hook data and no destination caller.
    function test_sweep_burnsTheWholeTotalToTheRouter() public {
        bytes32 id = _open();
        _redeem(id, operator, 100e6);
        _redeem(id, stranger, 50e6);

        vm.expectEmit(true, true, true, true, address(pool));
        emit SweepSent(60e6, 0);
        vm.prank(stranger);
        pool.sweep();

        assertEq(pool.unsweptFees(), 0, "fee total reset");
        assertEq(srcUsdc.balanceOf(address(pool)), DEPOSIT - 150e6, "only the unspent deposit stays");
        assertEq(srcUsdc.allowance(address(pool), address(srcMessenger)), 0, "no allowance left");

        bytes memory m = srcMessenger.lastMessage();
        assertEq(uint32(bytes4(_slice(m, 8, 4))), DST, "destination domain");
        assertEq(_word(108), bytes32(0), "anyone can receive");
        assertEq(_word(148 + 36), CctpMessage.toBytes32(address(router)), "mintRecipient");
        assertEq(uint256(_word(148 + 68)), 60e6, "amount");
        assertEq(_word(148 + 100), CctpMessage.toBytes32(address(pool)), "messageSender");
        assertEq(uint256(_word(148 + 132)), 0, "maxFee without getMinFeeAmount");
        assertEq(m.length, 148 + 228, "no hook data");
    }

    function test_sweep_usesMessengerMinFeeOnTheTotal() public {
        srcMessenger.setMinFee(14); // 0.14%
        bytes32 id = _open();
        _redeem(id, operator, 250e6);
        _redeem(id, stranger, 250e6);
        vm.expectEmit(true, true, true, true, address(pool));
        emit SweepSent(200e6, 280_000);
        pool.sweep();
        assertEq(uint256(_word(148 + 132)), (200e6 * 14) / 10_000, "maxFee = getMinFeeAmount");
    }

    /// A sweep empties the total, so a second needs the minimum again.
    function test_sweep_restartsTheTotal() public {
        bytes32 id = _open();
        _redeem(id, operator, 100e6);
        pool.sweep();
        _redeem(id, operator, 110e6);
        assertEq(pool.unsweptFees(), 4e6);
        vm.expectRevert(abi.encodeWithSelector(PaymentPoolBase.BelowMinSweep.selector, 4e6, MIN_SWEEP));
        pool.sweep();
        _redeem(id, operator, 200e6);
        pool.sweep();
        assertEq(uint256(_word(148 + 68)), 40e6, "amount");
    }

    /// A burn that the bridge refuses keeps the fee total for a later sweep.
    function test_sweep_bridgeRevertKeepsTheTotal() public {
        bytes32 id = _open();
        _redeem(id, operator, 100e6);
        vm.mockCallRevert(
            address(srcMessenger),
            abi.encodeWithSelector(ITokenMessengerV2.depositForBurn.selector),
            abi.encodeWithSignature("Error(string)", "Burn amount exceeds per tx limit")
        );
        vm.expectRevert("Burn amount exceeds per tx limit");
        pool.sweep();
        assertEq(pool.unsweptFees(), 40e6);

        vm.clearMockedCalls();
        pool.sweep();
        assertEq(pool.unsweptFees(), 0);
    }

    /// Two sweeps land end to end: a stranger receives each, and one `forward`
    /// pays both to the fee recipient.
    function test_sweep_landsAtTheFeeRecipient() public {
        bytes32 id = _open();
        _redeem(id, operator, 100e6);
        pool.sweep();
        bytes memory first = srcMessenger.lastMessage();
        _redeem(id, stranger, 75e6);
        pool.sweep();
        bytes memory second = srcMessenger.lastMessage();

        vm.startPrank(stranger);
        transmitter.receiveMessage(second, hex"01");
        transmitter.receiveMessage(first, hex"01");
        assertEq(dstUsdc.balanceOf(address(router)), 70e6, "the router holds both");
        router.forward();
        vm.stopPrank();

        assertEq(dstUsdc.balanceOf(feeRecipient), 70e6, "fee recipient takes the protocol share");
        assertEq(dstUsdc.balanceOf(address(router)), 0, "router is empty");
    }

    // -----------------------------------------------------------------
    // Pause
    // -----------------------------------------------------------------

    function test_pause_onlyPauser() public {
        vm.prank(stranger);
        vm.expectRevert(PaymentPoolBase.NotPauser.selector);
        pool.pause();
    }

    function test_pause_blocksInflowsOnly() public {
        bytes32 id = _open();
        _redeem(id, operator, 50e6);
        vm.prank(pauser);
        pool.pause();

        vm.prank(owner);
        vm.expectRevert(Pausable.EnforcedPause.selector);
        pool.openPool(DEPOSIT);
        vm.prank(owner);
        vm.expectRevert(Pausable.EnforcedPause.selector);
        pool.topUp(id, 1e6);

        _redeem(id, operator, 100e6);
        pool.sweep();
        assertEq(pool.unsweptFees(), 0, "sweep runs while paused");
        assertEq(srcUsdc.balanceOf(operator), 60e6, "redeem runs while paused");

        vm.prank(pauser);
        pool.unpause();
        vm.prank(owner);
        pool.topUp(id, 1e6);
    }

    function test_pause_sunsets() public {
        vm.warp(block.timestamp + 366 days);
        vm.prank(pauser);
        vm.expectRevert(SunsettingPausable.PauseExpired.selector);
        pool.pause();
    }

    function _slice(bytes memory b, uint256 start, uint256 len) internal pure returns (bytes memory out) {
        out = new bytes(len);
        for (uint256 i = 0; i < len; i++) {
            out[i] = b[start + i];
        }
    }
}
