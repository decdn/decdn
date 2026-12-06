// SPDX-License-Identifier: MIT
pragma solidity 0.8.28;

import { Test } from "forge-std/Test.sol";
import { ERC20 } from "@openzeppelin/contracts/token/ERC20/ERC20.sol";
import { IAccessControl } from "@openzeppelin/contracts/access/IAccessControl.sol";
import { Pausable } from "@openzeppelin/contracts/utils/Pausable.sol";

import { FeeRouter } from "../src/FeeRouter.sol";
import { GovernedAccessControl } from "../src/GovernedAccessControl.sol";
import { SunsettingPausable } from "../src/SunsettingPausable.sol";
import { IOperatorRegistry } from "../src/interfaces/IOperatorRegistry.sol";
import { MockOperatorRegistry } from "./mocks/MockOperatorRegistry.sol";

/// @dev Six-decimal USDC stand-in.
contract TestUSDC is ERC20 {
    constructor() ERC20("USDC", "USDC") {
        _mint(msg.sender, 1_000_000_000e6);
    }

    function decimals() public pure override returns (uint8) {
        return 6;
    }
}

contract FeeRouterTest is Test {
    TestUSDC internal usdc;
    MockOperatorRegistry internal opReg;
    FeeRouter internal router;

    address internal admin = address(0xA11CE);
    address internal adapter = address(0xCAFE);
    address internal operator = address(0xB0B);
    address internal recipient = address(0xD7);
    address internal pool = address(0x9001);

    uint32 internal constant SRC = 3;

    uint64 internal constant EPOCH = 7 days;
    uint256 internal constant MIB = 1_048_576;
    /// @dev 1 Gbps declared: the clamp is 1000 * 7 days * 125_000 bytes.
    uint256 internal constant MBPS = 1000;
    uint256 internal constant CLAMP = MBPS * uint256(EPOCH) * 125_000;

    event Deposited(
        address indexed depositor,
        address indexed operator,
        uint256 amount,
        uint256 servedBytes,
        uint256 credit,
        uint64 indexed epoch
    );
    event FeeRecipientUpdated(address indexed oldAddr, address indexed newAddr);
    event KnownPoolSet(address indexed adapter, uint32 indexed sourceDomain, address indexed pool, bool known);

    function setUp() public {
        usdc = new TestUSDC();
        opReg = new MockOperatorRegistry(EPOCH);
        opReg.set(operator, true, MBPS);

        router = _deployRouter(opReg, EPOCH, 1);

        vm.prank(admin);
        router.setKnownPool(adapter, SRC, pool, true);

        usdc.transfer(adapter, 1_000_000e6);
        vm.prank(adapter);
        usdc.approve(address(router), type(uint256).max);
        usdc.transfer(operator, 1000e6);
        vm.prank(operator);
        usdc.approve(address(router), type(uint256).max);
        vm.warp(EPOCH + 1);
    }

    function _deployRouter(IOperatorRegistry opReg_, uint64 epochLength_, uint256 floor_) internal returns (FeeRouter) {
        return new FeeRouter({
            usdc_: usdc,
            operatorRegistry_: opReg_,
            feeRecipient_: recipient,
            epochLength_: epochLength_,
            windowEpochs_: 13,
            deliveryFloor_: floor_,
            admin: admin
        });
    }

    /// @dev A sweep share from the known pool, deposited by the adapter.
    function _sweepDeposit(uint256 servedBytes, uint256 amount) internal {
        vm.prank(adapter);
        router.depositSweep(SRC, pool, operator, servedBytes, amount);
    }

    function _epoch() internal view returns (uint64) {
        return uint64(block.timestamp / EPOCH);
    }

    // -----------------------------------------------------------------
    // Constructor guards
    // -----------------------------------------------------------------

    function test_constructor_storesWiring() public view {
        assertEq(address(router.usdc()), address(usdc));
        assertEq(address(router.operatorRegistry()), address(opReg));
        assertEq(router.feeRecipient(), recipient);
        assertEq(router.epochLength(), EPOCH);
        assertEq(router.windowEpochs(), 13);
        assertEq(router.deliveryFloor(), 1);
    }

    function test_constructor_revertsOnEpochLengthMismatch() public {
        MockOperatorRegistry mismatched = new MockOperatorRegistry(EPOCH + 1 days);
        vm.expectRevert(abi.encodeWithSelector(FeeRouter.EpochLengthMismatch.selector, EPOCH + 1 days, EPOCH));
        _deployRouter(mismatched, EPOCH, 1);
    }

    function test_constructor_revertsOnZeroEpochLengthEvenWhenRegistryAgrees() public {
        MockOperatorRegistry zeroReg = new MockOperatorRegistry(0);
        vm.expectRevert(FeeRouter.ZeroEpochLength.selector);
        _deployRouter(zeroReg, 0, 1);
    }

    function test_constructor_revertsOnFloorOutOfBounds() public {
        vm.expectRevert(abi.encodeWithSelector(FeeRouter.DeliveryFloorOutOfBounds.selector, uint256(0)));
        _deployRouter(opReg, EPOCH, 0);
        vm.expectRevert(abi.encodeWithSelector(FeeRouter.DeliveryFloorOutOfBounds.selector, uint256(1001)));
        _deployRouter(opReg, EPOCH, 1001);
    }

    function test_constructor_revertsOnZeroAddresses() public {
        vm.expectRevert(FeeRouter.ZeroAddress.selector);
        new FeeRouter(usdc, opReg, address(0), EPOCH, 13, 1, admin);
        vm.expectRevert(FeeRouter.ZeroAddress.selector);
        new FeeRouter(usdc, IOperatorRegistry(address(0)), recipient, EPOCH, 13, 1, admin);
        vm.expectRevert(FeeRouter.ZeroAddress.selector);
        new FeeRouter(usdc, opReg, recipient, EPOCH, 13, 1, address(0));
    }

    // -----------------------------------------------------------------
    // deposit: payment
    // -----------------------------------------------------------------

    function test_deposit_wholeAmountLandsAtRecipient() public {
        uint256 adapterBefore = usdc.balanceOf(adapter);
        uint256 operatorBefore = usdc.balanceOf(operator);
        _sweepDeposit(0, 1000e6);
        assertEq(usdc.balanceOf(recipient), 1000e6, "whole deposit to recipient");
        assertEq(usdc.balanceOf(operator), operatorBefore, "operator paid nothing");
        assertEq(usdc.balanceOf(address(router)), 0, "router holds nothing");
        assertEq(adapterBefore - usdc.balanceOf(adapter), 1000e6, "adapter debited");
    }

    function test_deposit_dustLandsAtRecipient() public {
        _sweepDeposit(0, 1);
        assertEq(usdc.balanceOf(recipient), 1);
        assertEq(usdc.balanceOf(address(router)), 0);
    }

    function test_deposit_nonParticipatingOperatorPaysRecipientWithoutCredit() public {
        opReg.set(operator, false, MBPS);
        _sweepDeposit(5_000_000, 1000e6);
        assertEq(usdc.balanceOf(recipient), 1000e6, "whole deposit to recipient");
        assertEq(router.bytesPerEpoch(operator, _epoch()), 0, "no credit");
        assertEq(router.totalBytesPerEpoch(_epoch()), 0, "no total");
    }

    function test_deposit_unknownOperatorPaysRecipientWithoutCredit() public {
        address stranger = address(0x5EED);
        vm.prank(adapter);
        router.depositSweep(SRC, pool, stranger, 5_000_000, 10e6);
        assertEq(usdc.balanceOf(recipient), 10e6);
        assertEq(router.bytesPerEpoch(stranger, _epoch()), 0);
    }

    function test_deposit_creditOnlyInParticipatingEpochs() public {
        uint64 e = _epoch();
        opReg.setParticipatingAt(operator, e, false);
        opReg.setParticipatingAt(operator, e + 1, true);

        _sweepDeposit(100, 1e6);
        assertEq(router.bytesPerEpoch(operator, e), 0, "lapsed epoch credits nothing");

        vm.warp(block.timestamp + EPOCH);
        _sweepDeposit(100, 1e6);
        assertEq(router.bytesPerEpoch(operator, e + 1), 100, "participating epoch credits");
        assertEq(usdc.balanceOf(recipient), 2e6, "both deposits paid");
    }

    /// A direct deposit credits its caller and no one else.
    function test_deposit_creditsOnlyTheCaller() public {
        vm.prank(operator);
        router.deposit(7, 10e6);
        assertEq(router.bytesPerEpoch(operator, _epoch()), 7, "caller credited");
        assertEq(usdc.balanceOf(recipient), 10e6);

        vm.expectEmit(true, true, true, true, address(router));
        emit Deposited(adapter, adapter, 10e6, 7, 0, _epoch());
        vm.prank(adapter);
        router.deposit(7, 10e6);
        assertEq(router.bytesPerEpoch(operator, _epoch()), 7, "a third party cannot credit the operator");
        assertEq(router.totalBytesPerEpoch(_epoch()), 7, "total moves only with the operator's own deposit");
    }

    /// Any caller can deposit a sweep share; it earns weight only from a pool
    /// known for that caller and source domain.
    function test_depositSweep_creditsOnlyFromAKnownPool() public {
        address stranger = address(0x5157);
        usdc.transfer(stranger, 40e6);
        vm.startPrank(stranger);
        usdc.approve(address(router), 40e6);
        router.depositSweep(SRC, pool, operator, 7, 10e6);
        vm.stopPrank();
        assertEq(router.bytesPerEpoch(operator, _epoch()), 0, "pool not known for this adapter");

        vm.startPrank(adapter);
        router.depositSweep(SRC + 1, pool, operator, 7, 10e6);
        router.depositSweep(SRC, address(0x9002), operator, 7, 10e6);
        vm.stopPrank();
        assertEq(router.bytesPerEpoch(operator, _epoch()), 0, "wrong domain or pool");
        assertEq(router.totalBytesPerEpoch(_epoch()), 0, "no total");
        assertEq(usdc.balanceOf(recipient), 30e6, "every deposit paid");

        _sweepDeposit(7, 10e6);
        assertEq(router.bytesPerEpoch(operator, _epoch()), 7, "known pool credits");
    }

    function test_depositSweep_removedPoolCreditsNothing() public {
        vm.expectEmit(true, true, true, true, address(router));
        emit KnownPoolSet(adapter, SRC, pool, false);
        vm.prank(admin);
        router.setKnownPool(adapter, SRC, pool, false);
        assertFalse(router.isKnownPool(adapter, SRC, pool));

        _sweepDeposit(7, 10e6);
        assertEq(router.bytesPerEpoch(operator, _epoch()), 0);
        assertEq(usdc.balanceOf(recipient), 10e6, "deposit still paid");
    }

    function test_setKnownPool_setsAndEmits() public {
        address next = address(0x9003);
        assertFalse(router.isKnownPool(adapter, 0, next));
        vm.expectEmit(true, true, true, true, address(router));
        emit KnownPoolSet(adapter, 0, next, true);
        vm.prank(admin);
        router.setKnownPool(adapter, 0, next, true);
        assertTrue(router.isKnownPool(adapter, 0, next));
        assertFalse(router.isKnownPool(address(0xBEEF), 0, next), "keyed by adapter");
    }

    function test_setKnownPool_rejectsZeroAddresses() public {
        vm.startPrank(admin);
        vm.expectRevert(FeeRouter.ZeroAddress.selector);
        router.setKnownPool(address(0), SRC, pool, true);
        vm.expectRevert(FeeRouter.ZeroAddress.selector);
        router.setKnownPool(adapter, SRC, address(0), true);
        vm.stopPrank();
    }

    function test_deposit_revertsOnZeroOperatorOrAmount() public {
        vm.prank(adapter);
        vm.expectRevert(FeeRouter.ZeroAddress.selector);
        router.depositSweep(SRC, pool, address(0), 1, 1);
        vm.prank(adapter);
        vm.expectRevert(FeeRouter.ZeroAmount.selector);
        router.depositSweep(SRC, pool, operator, 1, 0);
        vm.prank(operator);
        vm.expectRevert(FeeRouter.ZeroAmount.selector);
        router.deposit(1, 0);
    }

    function test_deposit_revertsWhenPaused() public {
        bytes32 role = router.PAUSER_ROLE();
        vm.startPrank(admin);
        router.grantRole(role, admin);
        router.pause();
        vm.stopPrank();

        vm.prank(adapter);
        vm.expectRevert(Pausable.EnforcedPause.selector);
        router.depositSweep(SRC, pool, operator, 1, 1e6);
        vm.prank(operator);
        vm.expectRevert(Pausable.EnforcedPause.selector);
        router.deposit(1, 1e6);
    }

    function test_deposit_emitsDeposited() public {
        vm.expectEmit(true, true, true, true, address(router));
        emit Deposited(adapter, operator, 1000e6, 42, 42, _epoch());
        _sweepDeposit(42, 1000e6);
    }

    function test_deposit_emitsZeroCreditWhenNotParticipating() public {
        opReg.set(operator, false, MBPS);
        vm.expectEmit(true, true, true, true, address(router));
        emit Deposited(adapter, operator, 1000e6, 42, 0, _epoch());
        _sweepDeposit(42, 1000e6);
    }

    // -----------------------------------------------------------------
    // deposit: credit
    // -----------------------------------------------------------------

    /// At floor 1 one USDC base unit buys one MiB of credit, so `bytes` binds here.
    function test_deposit_creditIsBytesWhenDepositCoversThem() public {
        _sweepDeposit(1_000_000, 1000e6);
        assertEq(router.bytesPerEpoch(operator, _epoch()), 1_000_000);
        assertEq(router.totalBytesPerEpoch(_epoch()), 1_000_000);
    }

    /// A 25-base-unit deposit at floor 1 backs 25 MiB, below the claimed bytes.
    function test_deposit_creditIsCappedByDeposit() public {
        _sweepDeposit(1000 * MIB, 25);
        assertEq(router.bytesPerEpoch(operator, _epoch()), 25 * MIB);
    }

    function test_deposit_floorPricesCredit() public {
        vm.prank(admin);
        router.setDeliveryFloor(1000);
        // 1000e6 base units at 1000 per MiB back 1_000_000 MiB.
        _sweepDeposit(type(uint64).max, 1000e6);
        uint256 backed = 1_000_000 * MIB;
        assertEq(router.bytesPerEpoch(operator, _epoch()), backed > CLAMP ? CLAMP : backed);

        vm.warp(block.timestamp + EPOCH);
        _sweepDeposit(type(uint64).max, 1000);
        assertEq(router.bytesPerEpoch(operator, _epoch()), MIB, "1000 base units back 1 MiB");
    }

    function test_deposit_capacityClampBindsOperatorAndTotal() public {
        _sweepDeposit(CLAMP - 10, 1_000_000e6 / 10);
        _sweepDeposit(100, 1e6);
        assertEq(router.bytesPerEpoch(operator, _epoch()), CLAMP, "operator clamped");
        assertEq(router.totalBytesPerEpoch(_epoch()), CLAMP, "total clamped alike");
        _sweepDeposit(100, 1e6);
        assertEq(router.bytesPerEpoch(operator, _epoch()), CLAMP, "no room left");
    }

    /// The direct path prices credit the same way: 25 base units back 25 MiB.
    function test_deposit_directCreditIsCappedByDeposit() public {
        vm.prank(operator);
        router.deposit(1000 * MIB, 25);
        assertEq(router.bytesPerEpoch(operator, _epoch()), 25 * MIB);
    }

    /// Both paths fill one clamp: once sweeps fill the operator's room, a
    /// self-deposit credits nothing more, and still pays the recipient.
    function test_deposit_clampIsSharedAcrossPaths() public {
        _sweepDeposit(CLAMP, 1_000_000e6 / 10);
        assertEq(router.bytesPerEpoch(operator, _epoch()), CLAMP);
        uint256 recipientBefore = usdc.balanceOf(recipient);
        vm.prank(operator);
        router.deposit(100, 1e6);
        assertEq(router.bytesPerEpoch(operator, _epoch()), CLAMP, "no room left for a self-deposit");
        assertEq(router.totalBytesPerEpoch(_epoch()), CLAMP);
        assertEq(usdc.balanceOf(recipient) - recipientBefore, 1e6, "the self-deposit still pays");
    }

    function test_deposit_zeroDeclaredCapacityCreditsNothing() public {
        opReg.set(operator, true, 0);
        _sweepDeposit(1000, 1000e6);
        assertEq(router.bytesPerEpoch(operator, _epoch()), 0);
        assertEq(usdc.balanceOf(recipient), 1000e6, "deposit still paid");
    }

    /// The clamp reads the capacity of the arrival epoch: a change the
    /// registry records for another epoch leaves this epoch's clamp alone.
    function test_deposit_clampReadsArrivalEpochCapacity() public {
        uint64 e = _epoch();
        opReg.setDeclaredMbpsAtEpoch(operator, e, 1);
        opReg.setDeclaredMbpsAtEpoch(operator, e + 1, MBPS);
        uint256 smallClamp = uint256(EPOCH) * 125_000;

        _sweepDeposit(CLAMP, 1_000_000e6 / 10);
        assertEq(router.bytesPerEpoch(operator, e), smallClamp, "clamped to the arrival-epoch capacity");

        vm.warp(block.timestamp + EPOCH);
        _sweepDeposit(CLAMP, 1_000_000e6 / 10);
        assertEq(router.bytesPerEpoch(operator, e + 1), CLAMP, "next epoch clamps to its own capacity");
        assertEq(router.bytesPerEpoch(operator, e), smallClamp, "earlier epoch untouched");
    }

    function test_deposit_stampsArrivalEpoch() public {
        _sweepDeposit(10, 1e6);
        uint64 first = _epoch();
        vm.warp(block.timestamp + EPOCH);
        _sweepDeposit(20, 1e6);
        assertEq(router.bytesPerEpoch(operator, first), 10);
        assertEq(router.bytesPerEpoch(operator, first + 1), 20);
    }

    // -----------------------------------------------------------------
    // Windows
    // -----------------------------------------------------------------

    function test_bytesInWindow_sumsTrailingWindow() public {
        for (uint64 i = 1; i <= 4; i++) {
            vm.warp(uint256(i) * EPOCH + 1);
            _sweepDeposit(i * 1000, 100e6);
        }
        assertEq(router.bytesInWindow(operator, 4, 4), 10_000);
        assertEq(router.totalBytesInWindow(4, 4), 10_000);
    }

    function test_bytesInWindow_clampsOversizedWindow() public {
        for (uint64 i = 1; i <= 4; i++) {
            vm.warp(uint256(i) * EPOCH + 1);
            _sweepDeposit(i * 1000, 100e6);
        }
        uint256 clamped = router.bytesInWindow(operator, 4, type(uint64).max);
        assertEq(clamped, 10_000);
        assertEq(clamped, router.bytesInWindow(operator, 4, 26));
        assertEq(router.totalBytesInWindow(4, type(uint64).max), router.totalBytesInWindow(4, 26));
    }

    function test_bytesInWindow_zeroWindowReturnsZero() public view {
        assertEq(router.bytesInWindow(operator, 100, 0), 0);
        assertEq(router.totalBytesInWindow(100, 0), 0);
    }

    function test_setWindowEpochs_enforcesBounds() public {
        vm.startPrank(admin);
        vm.expectRevert(abi.encodeWithSelector(FeeRouter.WindowOutOfBounds.selector, uint64(3), uint64(4), uint64(26)));
        router.setWindowEpochs(3);
        vm.expectRevert(abi.encodeWithSelector(FeeRouter.WindowOutOfBounds.selector, uint64(27), uint64(4), uint64(26)));
        router.setWindowEpochs(27);
        router.setWindowEpochs(20);
        vm.stopPrank();
        assertEq(router.windowEpochs(), 20);
    }

    // -----------------------------------------------------------------
    // Governance setters
    // -----------------------------------------------------------------

    function test_setFeeRecipient_redirectsDeposits() public {
        address next = address(0xFEE);
        vm.expectEmit(true, true, false, false, address(router));
        emit FeeRecipientUpdated(recipient, next);
        vm.prank(admin);
        router.setFeeRecipient(next);
        assertEq(router.feeRecipient(), next);

        _sweepDeposit(0, 5e6);
        assertEq(usdc.balanceOf(next), 5e6, "new recipient paid");
        assertEq(usdc.balanceOf(recipient), 0, "old recipient unpaid");
    }

    function test_setFeeRecipient_rejectsZero() public {
        vm.prank(admin);
        vm.expectRevert(FeeRouter.ZeroAddress.selector);
        router.setFeeRecipient(address(0));
    }

    /// The governance caller (the Timelock) cannot name itself: an ordinary
    /// proposal could spend fees it held.
    function test_setFeeRecipient_rejectsCaller() public {
        vm.prank(admin);
        vm.expectRevert(abi.encodeWithSelector(FeeRouter.RecipientIsGovernance.selector, admin));
        router.setFeeRecipient(admin);
    }

    /// The registry pointer is immutable: the router exposes no setter for it.
    function test_operatorRegistry_hasNoSetter() public {
        vm.prank(admin);
        (bool ok,) = address(router).call(abi.encodeWithSignature("setOperatorRegistry(address)", address(0x1234)));
        assertFalse(ok, "setOperatorRegistry");
        assertEq(address(router.operatorRegistry()), address(opReg));
    }

    function test_setDeliveryFloor_enforcesBounds() public {
        vm.startPrank(admin);
        vm.expectRevert(abi.encodeWithSelector(FeeRouter.DeliveryFloorOutOfBounds.selector, uint256(0)));
        router.setDeliveryFloor(0);
        vm.expectRevert(abi.encodeWithSelector(FeeRouter.DeliveryFloorOutOfBounds.selector, uint256(1001)));
        router.setDeliveryFloor(1001);
        router.setDeliveryFloor(1000);
        vm.stopPrank();
        assertEq(router.deliveryFloor(), 1000);
    }

    function test_setters_revertWithoutRole() public {
        bytes32 gov = router.GOVERNANCE_ROLE();
        vm.startPrank(operator);
        _expectMissingRole(operator, gov);
        router.setFeeRecipient(address(0x9999));
        _expectMissingRole(operator, gov);
        router.setDeliveryFloor(2);
        _expectMissingRole(operator, gov);
        router.setWindowEpochs(20);
        _expectMissingRole(operator, gov);
        router.setKnownPool(adapter, SRC, address(0x9003), true);
        vm.stopPrank();
    }

    // -----------------------------------------------------------------
    // Pause
    // -----------------------------------------------------------------

    function test_pause_revertsAfterSunset() public {
        bytes32 pauserRole = router.PAUSER_ROLE();
        vm.prank(admin);
        router.grantRole(pauserRole, admin);

        vm.warp(block.timestamp + 366 days);
        vm.prank(admin);
        vm.expectRevert(SunsettingPausable.PauseExpired.selector);
        router.pause();
    }

    function test_pause_revertsWithoutRole() public {
        bytes32 pauserRole = router.PAUSER_ROLE();
        _expectMissingRole(operator, pauserRole);
        vm.prank(operator);
        router.pause();
    }

    function test_renounceRole_governanceRoleReverts() public {
        bytes32 gov = router.GOVERNANCE_ROLE();
        vm.prank(admin);
        vm.expectRevert(GovernedAccessControl.GovernanceRoleNotRenounceable.selector);
        router.renounceRole(gov, admin);
        assertTrue(router.hasRole(gov, admin), "admin keeps governance");
    }

    function _expectMissingRole(address caller, bytes32 role) internal {
        vm.expectRevert(abi.encodeWithSelector(IAccessControl.AccessControlUnauthorizedAccount.selector, caller, role));
    }
}
