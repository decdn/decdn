// SPDX-License-Identifier: MIT
pragma solidity 0.8.28;

import { Test, Vm } from "forge-std/Test.sol";

import { IAccessControl } from "@openzeppelin/contracts/access/IAccessControl.sol";
import { Pausable } from "@openzeppelin/contracts/utils/Pausable.sol";
import { IERC20 } from "@openzeppelin/contracts/token/ERC20/IERC20.sol";

import { OperatorRegistry } from "../src/OperatorRegistry.sol";
import { GovernedAccessControl } from "../src/GovernedAccessControl.sol";
import { SunsettingPausable } from "../src/SunsettingPausable.sol";
import { Token } from "../src/Token.sol";

/// @notice Shared deployment and helpers for the `OperatorRegistry` suites.
/// @dev    `k = 1e9` with the 1B genesis supply gives a rate of exactly 1
///         TOKEN per Mbps per epoch, so a 100 Mbps seat burns 100 TOKEN an
///         epoch. The clock starts at a realistic timestamp so epoch numbers
///         are large and `e0 - 1` is a valid epoch.
abstract contract OperatorRegistryFixture is Test {
    uint256 internal constant K = 1e9;
    uint256 internal constant RATE0 = 1e18;
    uint256 internal constant SUPPLY0 = 1_000_000_000e18;
    uint64 internal constant EPOCH = 7 days;
    uint256 internal constant START_TS = 1_800_000_000;
    uint256 internal constant MAX_MULTIADDR = 1024;
    uint256 internal constant OP_TOKENS = 1_000_000e18;
    bytes32 internal constant TERMS_HASH = keccak256("decdn operator terms v1");
    address internal constant SINK = address(0x5111C);

    Token internal token;
    OperatorRegistry internal registry;

    address internal admin = address(0xA11CE);
    address internal foundation = address(0xF00D);
    uint64 internal e0;

    function setUp() public virtual {
        vm.warp(START_TS);
        token = new Token(admin);
        registry = new OperatorRegistry(token, admin, K, TERMS_HASH);
        e0 = _ep();

        bytes32 pauser = registry.PAUSER_ROLE();
        bytes32 foundationRole = registry.FOUNDATION_ROLE();
        vm.startPrank(admin);
        registry.grantRole(foundationRole, foundation);
        token.approve(address(registry), type(uint256).max);
        vm.stopPrank();
        vm.prank(foundation);
        registry.grantRole(pauser, admin);
    }

    function _ep() internal view returns (uint64) {
        return uint64(block.timestamp / EPOCH);
    }

    function _warpEpochs(uint256 n) internal {
        vm.warp(block.timestamp + n * EPOCH);
    }

    /// @dev The rate an epoch appended now would get.
    function _liveRate() internal view returns (uint256) {
        return registry.k() * token.totalSupply() / 1e18;
    }

    function _newOp(string memory label) internal returns (address op) {
        op = makeAddr(label);
        vm.prank(admin);
        token.transfer(op, OP_TOKENS);
        vm.prank(op);
        token.approve(address(registry), type(uint256).max);
    }

    function _nodeId(address op) internal pure returns (bytes32) {
        return keccak256(abi.encode("nodeId", op));
    }

    function _register(address op) internal {
        vm.prank(op);
        registry.registerNode(_nodeId(op), hex"c0ffee", "us-east", TERMS_HASH);
    }

    function _fund(address op, uint256 amount) internal {
        vm.prank(op);
        registry.fund(op, amount);
    }

    function _declare(address op, uint256 mbps) internal {
        vm.prank(op);
        registry.declareMbps(mbps);
    }

    /// @dev Settle `op` without moving its deposit or declaration: the
    ///      operator re-declares its current capacity.
    function _poke(address op) internal {
        uint256 mbps = registry.declaredMbps(op);
        vm.prank(op);
        registry.declareMbps(mbps);
    }

    /// @dev A fresh operator that declares `mbps` (when non-zero), funds
    ///      `deposit` (when non-zero) and registers.
    function _onboard(string memory label, uint256 mbps, uint256 deposit) internal returns (address op) {
        op = _newOp(label);
        if (mbps != 0) _declare(op, mbps);
        if (deposit != 0) _fund(op, deposit);
        _register(op);
    }

    function _deposit(address op) internal view returns (uint256 dep) {
        (dep,) = registry.depositOf(op);
    }

    /// @dev `caller` cannot add `amount` to `op`'s deposit: it is under
    ///      `minimum`, one epoch's burn.
    function _refusesTopUp(address caller, address op, uint256 amount, uint256 minimum) internal {
        vm.prank(caller);
        vm.expectRevert(abi.encodeWithSelector(OperatorRegistry.TopUpBelowOneEpoch.selector, amount, minimum));
        registry.fund(op, amount);
    }

    function _expectMissingRole(address caller, bytes32 role) internal {
        vm.expectRevert(abi.encodeWithSelector(IAccessControl.AccessControlUnauthorizedAccount.selector, caller, role));
    }
}

/// @title OperatorRegistry unit tests
/// @notice The deposit and burn (`fund`, `withdraw`, `rejoin`,
///         `declareMbps`, lazy settlement, sticky lapse), governance of `k`
///         and the floor, the participation views, and the node registry.
contract OperatorRegistryTest is OperatorRegistryFixture {
    // -----------------------------------------------------------------
    // Construction
    // -----------------------------------------------------------------

    function test_constructor_initialState() public view {
        assertEq(address(registry.token()), address(token));
        assertEq(registry.startEpoch(), e0 + 1, "the index starts the epoch after deploy");
        assertEq(registry.k(), K);
        assertEq(registry.minDeclaredMbps(), 100);
        assertEq(registry.epochLength(), EPOCH);
        assertEq(registry.currentTermsHash(), TERMS_HASH);
        assertEq(registry.currentRate(), RATE0, "the deploy epoch reads the live rate");
        assertEq(registry.cumulativeRate(e0 - 1), 0);
        assertEq(registry.cumulativeRate(e0), 0, "the deploy epoch is never charged");
        assertEq(registry.cumulativeRate(e0 + 1), RATE0);
        assertEq(registry.cumulativeRate(e0 + 5), 5 * RATE0, "unappended epochs project at the live rate");
        assertTrue(registry.hasRole(registry.GOVERNANCE_ROLE(), admin));
        assertTrue(registry.hasRole(registry.DEFAULT_ADMIN_ROLE(), admin));
    }

    function test_currentRate_deployEpochFollowsLiveSupplyAndK() public {
        vm.prank(admin);
        token.burn(500_000_000e18);
        assertEq(registry.currentRate(), 0.5e18);
        vm.prank(admin);
        registry.scaleK(12_000, e0);
        assertEq(registry.currentRate(), 0.6e18);
        _warpEpochs(1);
        assertEq(registry.currentRate(), 0.6e18);
        assertEq(registry.cumulativeRate(e0 + 1), 0.6e18);
    }

    /// @notice A registry deployed in epoch 0 runs: the index starts at
    ///         epoch 1 and an operator joining in epoch 0 pays from epoch 1.
    function test_deployInEpochZero_chargesFromEpochOne() public {
        vm.warp(1000);
        OperatorRegistry early = new OperatorRegistry(token, admin, K, TERMS_HASH);
        assertEq(early.startEpoch(), 1);
        assertEq(early.currentRate(), RATE0);
        assertEq(early.cumulativeRate(0), 0);

        address op = _newOp("op");
        vm.startPrank(op);
        token.approve(address(early), type(uint256).max);
        early.fund(op, 1000e18);
        early.registerNode(_nodeId(op), hex"", "", TERMS_HASH);
        early.declareMbps(0);
        vm.stopPrank();
        assertEq(early.participatingSince(op), 1);
        assertFalse(early.isParticipating(op, 0));
        assertTrue(early.isParticipating(op, 1));

        vm.warp(1000 + 3 * EPOCH);
        vm.prank(op);
        early.declareMbps(0);
        (uint256 dep, uint64 paidThrough) = early.depositOf(op);
        assertEq(dep, 1000e18 - 300e18);
        assertEq(paidThrough, 3);
    }

    /// @notice Governance can step `k` in the deploy epoch, epoch 0 included:
    ///         the step's limits measure from the launch `k`.
    function test_scaleK_inDeployEpochZero() public {
        vm.warp(1000);
        OperatorRegistry early = new OperatorRegistry(token, admin, K, TERMS_HASH);
        vm.prank(admin);
        early.scaleK(12_000, 0);
        assertEq(early.k(), 1.2e9);
    }

    function test_constructor_rolesGranted() public view {
        assertTrue(registry.hasRole(registry.GOVERNANCE_ROLE(), admin));
        assertTrue(registry.hasRole(registry.DEFAULT_ADMIN_ROLE(), admin));
    }

    function test_constructor_revertsOnZeroAddresses() public {
        vm.expectRevert(OperatorRegistry.ZeroAddress.selector);
        new OperatorRegistry(IERC20(address(0)), admin, K, TERMS_HASH);
        vm.expectRevert(OperatorRegistry.ZeroAddress.selector);
        new OperatorRegistry(token, address(0), K, TERMS_HASH);
    }

    function test_constructor_revertsOnZeroK() public {
        vm.expectRevert(abi.encodeWithSelector(OperatorRegistry.KStepOutOfBounds.selector, 0, 0));
        new OperatorRegistry(token, admin, 0, TERMS_HASH);
    }

    function test_constructor_revertsOnZeroTermsHash() public {
        vm.expectRevert(OperatorRegistry.ZeroTermsHash.selector);
        new OperatorRegistry(token, admin, K, bytes32(0));
    }

    function test_frozenConstants_readable() public view {
        assertEq(registry.maxMultiaddrSize(), 1024);
        assertEq(registry.MAX_MULTIADDR_SIZE(), 1024);
    }

    // -----------------------------------------------------------------
    // Joining: register, the operator's own fund, rejoin all start the run next epoch
    // -----------------------------------------------------------------

    function test_register_withDeposit_joinsFromNextEpoch() public {
        address op = _newOp("op");
        _fund(op, 1000e18);
        assertEq(registry.participatingSince(op), 0, "funding an unregistered address joins nothing");

        vm.expectEmit(true, false, false, true, address(registry));
        emit OperatorRegistry.EffectiveMbpsUpdated(op, e0 + 1, 100);
        vm.expectEmit(true, false, false, true, address(registry));
        emit OperatorRegistry.Joined(op, e0 + 1, 100);
        _register(op);

        assertTrue(registry.isRegistered(op));
        assertEq(registry.participatingSince(op), e0 + 1);
        assertFalse(registry.isParticipating(op, e0), "the join epoch itself is not a run epoch");
        assertTrue(registry.isParticipating(op, e0 + 1));
        assertFalse(registry.isActive(op));
        assertEq(registry.floorMbps(op), 100);
        assertEq(registry.effectiveMbps(op), 100);
        (uint256 dep, uint64 paidThrough) = registry.depositOf(op);
        assertEq(dep, 1000e18);
        assertEq(paidThrough, e0);

        _warpEpochs(1);
        assertTrue(registry.isActive(op));
        (bytes32 nodeId, bool active) = registry.nodeIdOf(op);
        assertEq(nodeId, _nodeId(op));
        assertTrue(active);
    }

    function test_register_withoutDeposit_thenFund_joinsFromNextEpoch() public {
        address op = _newOp("op");
        _register(op);
        assertEq(registry.participatingSince(op), 0);

        _warpEpochs(1);
        _fund(op, 99e18);
        assertEq(registry.participatingSince(op), 0, "short of one epoch at the current rate");

        vm.expectEmit(true, false, false, true, address(registry));
        emit OperatorRegistry.Joined(op, e0 + 2, 100);
        _fund(op, 1e18);
        assertEq(registry.participatingSince(op), e0 + 2);
        assertFalse(registry.isParticipating(op, e0 + 1));
        assertTrue(registry.isParticipating(op, e0 + 2));
    }

    function test_fund_isPermissionless() public {
        address op = _newOp("op");
        _register(op);
        address patron = _newOp("patron");

        vm.expectEmit(true, true, false, true, address(registry));
        emit OperatorRegistry.Funded(op, patron, 500e18, 500e18);
        vm.prank(patron);
        registry.fund(op, 500e18);

        assertEq(_deposit(op), 500e18);
        assertEq(_deposit(patron), 0);
        assertEq(registry.participatingSince(op), 0, "a patron's fund starts no run");
        assertEq(token.balanceOf(address(registry)), 500e18);

        vm.prank(op);
        registry.rejoin();
        assertEq(registry.participatingSince(op), e0 + 1, "the operator starts its own run");
    }

    /// An operator with no run whose deposit comes to cover an epoch (here,
    /// by a lower declaration) stays out when another caller funds it: only
    /// the operator's own fund joins.
    function test_fund_byOtherCallerNeverStartsRun() public {
        address op = _newOp("op");
        _declare(op, 1000);
        _fund(op, 500e18);
        _register(op);
        assertEq(registry.participatingSince(op), 0, "500 TOKEN is short of a 1000 Mbps epoch");

        _declare(op, 100);
        assertEq(registry.participatingSince(op), 0, "a declaration starts no run");

        address stranger = _newOp("stranger");
        uint256 oneEpoch = 100 * _liveRate();
        vm.prank(stranger);
        registry.fund(op, oneEpoch);
        assertEq(registry.participatingSince(op), 0, "a stranger's fund starts no run");

        _warpEpochs(3);
        _poke(op);
        assertEq(_deposit(op), 500e18 + oneEpoch, "nothing burns without a run");

        _fund(op, 1);
        assertEq(registry.participatingSince(op), _ep() + 1, "the operator's own fund joins");
    }

    /// A lapse that a stranger's fund settles leaves the operator out, also
    /// when the live floor is under the run's floor and the deposit left
    /// covers an epoch at it. The fund settles first, so its minimum is one
    /// epoch at the live floor, not at the floor of the lapsed run.
    function test_fund_byOtherCallerSettlesLapseWithoutRejoin() public {
        vm.prank(admin);
        registry.setMinDeclaredMbps(500);
        address op = _onboard("op", 0, 750e18); // 1.5 epochs at the 500 Mbps floor
        assertEq(registry.floorMbps(op), 500);
        vm.prank(admin);
        registry.setMinDeclaredMbps(100);

        _warpEpochs(2); // e0+1 is paid at 500 Mbps; e0+2 lapses with 250 TOKEN left
        address stranger = _newOp("stranger");
        uint256 minimum = 100 * _liveRate();
        assertGe(registry.projectedDeposit(op), minimum, "the rest covers an epoch at the live floor");
        _refusesTopUp(stranger, op, minimum - 1, minimum);

        vm.expectEmit(true, false, false, true, address(registry));
        emit OperatorRegistry.Lapsed(op, e0 + 2);
        vm.prank(stranger);
        registry.fund(op, minimum);
        assertEq(registry.participatingSince(op), 0, "a stranger's fund starts no run");
        uint256 left = _deposit(op);
        assertEq(left, 250e18 + minimum);

        _warpEpochs(3);
        _poke(op);
        assertEq(_deposit(op), left, "nothing burns without a run");
    }

    /// An origin registers with no deposit and never participates, also when
    /// another caller funds a deposit that covers many epochs.
    function test_fund_byOtherCallerNeverJoinsOrigin() public {
        address origin = _newOp("origin");
        _register(origin);
        address patron = _newOp("patron");
        vm.prank(patron);
        registry.fund(origin, 1000e18);
        assertEq(registry.participatingSince(origin), 0);

        _warpEpochs(5);
        assertEq(registry.projectedDeposit(origin), 1000e18, "nothing burns without a run");
        assertFalse(registry.isParticipating(origin, _ep()));
    }

    /// An operator that lets its run lapse keeps the rest of the deposit: a
    /// stranger cannot add the last bit of an epoch and burn that rest.
    function test_fund_byOtherCallerShortOfOneEpochReverts() public {
        address op = _onboard("op", 1000, 1999e18);
        address stranger = _newOp("stranger");
        _warpEpochs(1); // pays 1,000 TOKEN and leaves 999, short of the next epoch
        _poke(op);
        uint256 rest = _deposit(op);
        uint256 minimum = 1000 * _liveRate();
        assertLt(rest, minimum, "the rest is short of one epoch");
        uint256 gap = minimum - rest;

        _refusesTopUp(stranger, op, gap, minimum);

        _warpEpochs(1);
        registry.poke(op);
        assertEq(registry.participatingSince(op), 0, "the run lapses");
        assertEq(_deposit(op), rest, "the rest stays the operator's");
    }

    /// The minimum is one epoch exactly: one wei less reverts. A top-up of one
    /// epoch pays for the epoch it adds, so the operator's rest does not burn.
    function test_fund_byOtherCallerOfOneEpochPaysForItself() public {
        address op = _onboard("op", 1000, 1999e18);
        address patron = _newOp("patron");
        _warpEpochs(1);
        _poke(op);
        uint256 rest = _deposit(op);
        uint256 minimum = 1000 * _liveRate();

        _refusesTopUp(patron, op, minimum - 1, minimum);

        vm.prank(patron);
        registry.fund(op, minimum);
        assertEq(_deposit(op), rest + minimum);
        assertEq(registry.participatingSince(op), e0 + 1, "the top-up keeps the run");

        _warpEpochs(1);
        assertTrue(registry.isActive(op), "the top-up pays one more epoch");
        registry.poke(op);
        assertEq(_deposit(op), rest, "the top-up paid the whole epoch");
    }

    /// A run that starts next epoch is a run: the minimum holds from the join.
    function test_fund_byOtherCallerMinimumHoldsBeforeTheRunStarts() public {
        address op = _onboard("op", 1000, 1999e18);
        assertEq(registry.participatingSince(op), _ep() + 1);
        _refusesTopUp(_newOp("stranger"), op, 1e18, 1000 * _liveRate());
    }

    /// The next run burns a top-up that lands with no run, so the minimum holds
    /// for an operator that funds its deposit and registers later.
    function test_fund_byOtherCallerMinimumHoldsBeforeRegistration() public {
        address op = _newOp("op");
        _declare(op, 1000);
        _fund(op, 1999e18);
        assertFalse(registry.isRegistered(op));
        _refusesTopUp(_newOp("stranger"), op, 1e18, 1000 * _liveRate());

        _register(op);
        _warpEpochs(2);
        registry.poke(op);
        assertEq(_deposit(op), 999e18, "the rest stays the operator's");
    }

    /// The minimum holds between a lapse and the operator's next run.
    function test_fund_byOtherCallerMinimumHoldsAfterALapse() public {
        address op = _onboard("op", 1000, 1999e18);
        _warpEpochs(2);
        registry.poke(op);
        assertEq(registry.participatingSince(op), 0, "the run lapses");
        _refusesTopUp(_newOp("stranger"), op, 1e18, 1000 * _liveRate());
    }

    /// The minimum holds between a deregistration and the next registration.
    function test_fund_byOtherCallerMinimumHoldsAfterDeregistration() public {
        address op = _onboard("op", 1000, 1999e18);
        vm.prank(op);
        registry.deregisterNode();
        _refusesTopUp(_newOp("stranger"), op, 1e18, 1000 * _liveRate());
    }

    /// With no run, the minimum is one epoch at what a join pays: the live
    /// floor, for an address that has declared nothing.
    function test_fund_byOtherCallerMinimumWithNoRunUsesTheLiveFloor() public {
        vm.prank(admin);
        registry.setMinDeclaredMbps(500);
        address op = makeAddr("nothing-declared");
        address patron = _newOp("patron");
        uint256 minimum = 500 * _liveRate();
        _refusesTopUp(patron, op, minimum - 1, minimum);

        vm.prank(patron);
        registry.fund(op, minimum);
        assertEq(_deposit(op), minimum);
    }

    /// The minimum follows what the operator pays, which is its floor when it
    /// declares less, and the floor its run holds after governance moves it.
    function test_fund_byOtherCallerMinimumUsesTheRunsFloor() public {
        vm.prank(admin);
        registry.setMinDeclaredMbps(500);
        address op = _onboard("op", 0, 10_000e18);
        vm.prank(admin);
        registry.setMinDeclaredMbps(100);
        address stranger = _newOp("stranger");
        uint256 minimum = 500 * _liveRate();

        _refusesTopUp(stranger, op, 100e18, minimum);

        vm.prank(stranger);
        registry.fund(op, minimum);
        assertEq(_deposit(op), 10_000e18 + minimum);
    }

    /// The operator adds any amount to its own deposit during a run.
    function test_fund_bySelfHasNoMinimum() public {
        address op = _onboard("op", 1000, 1999e18);
        _fund(op, 1);
        assertEq(_deposit(op), 1999e18 + 1);
    }

    function test_fund_revertsOnZeroOperatorOrAmount() public {
        address op = _newOp("op");
        vm.prank(op);
        vm.expectRevert(OperatorRegistry.ZeroAddress.selector);
        registry.fund(address(0), 1e18);
        vm.prank(op);
        vm.expectRevert(OperatorRegistry.ZeroAmount.selector);
        registry.fund(op, 0);
    }

    function test_join_exactOneEpochDeposit_participatesOneEpoch() public {
        address op = _onboard("op", 0, 100e18);
        assertEq(registry.participatingSince(op), e0 + 1);
        assertTrue(registry.isParticipating(op, e0 + 1));
        assertFalse(registry.isParticipating(op, e0 + 2));

        _warpEpochs(2);
        assertEq(registry.projectedDeposit(op), 0);
        vm.expectEmit(true, false, false, true, address(registry));
        emit OperatorRegistry.Lapsed(op, e0 + 2);
        vm.expectEmit(true, false, false, true, address(registry));
        emit OperatorRegistry.Charged(op, 100e18, e0 + 1);
        _poke(op);
        assertEq(_deposit(op), 0);
        assertEq(registry.participatingSince(op), 0);
    }

    function test_join_oneWeiShortDoesNotJoin() public {
        address op = _onboard("op", 0, 100e18 - 1);
        assertEq(registry.participatingSince(op), 0);
        assertFalse(registry.isParticipating(op, e0 + 1));
    }

    function test_join_needsDeclaredCapacityAboveFloor() public {
        address op = _onboard("op", 250, 249e18);
        assertEq(registry.participatingSince(op), 0, "d = 250 needs 250 TOKEN");
        _fund(op, 1e18);
        assertEq(registry.participatingSince(op), e0 + 1);
        assertEq(registry.declaredMbpsAtEpoch(op, e0 + 1), 250);
    }

    // -----------------------------------------------------------------
    // The charge: Σ d × rate over the run's epochs
    // -----------------------------------------------------------------

    function test_charge_multiEpochCatchUp() public {
        address op = _onboard("op", 0, 10_000e18);
        _warpEpochs(4);

        assertEq(registry.projectedDeposit(op), 10_000e18 - 400e18);
        assertEq(_deposit(op), 10_000e18, "the charge is lazy");

        vm.expectEmit(true, false, false, true, address(registry));
        emit OperatorRegistry.Charged(op, 400e18, e0 + 4);
        _poke(op);

        (uint256 dep, uint64 paidThrough) = registry.depositOf(op);
        assertEq(dep, 9600e18);
        assertEq(paidThrough, e0 + 4);
        assertEq(token.totalSupply(), SUPPLY0 - 400e18, "the charge is burned");
        assertEq(token.balanceOf(address(registry)), 9600e18);

        // A second settle in the same epoch charges nothing.
        _poke(op);
        assertEq(_deposit(op), 9600e18);
    }

    function test_charge_usesDeclaredCapacityAboveFloor() public {
        address op = _onboard("op", 750, 10_000e18);
        _warpEpochs(3);
        _poke(op);
        assertEq(_deposit(op), 10_000e18 - 3 * 750e18);
    }

    function test_charge_skippedEpochsTakeTheRateAtCatchUp() public {
        address op = _onboard("op", 0, 10_000e18);
        _warpEpochs(2);
        // Nothing touches the index in e0+1 or e0+2; a holder burn lowers
        // the supply before the catch-up appends them.
        vm.prank(admin);
        token.burn(250_000_000e18);
        _warpEpochs(2);
        uint256 r = _liveRate();
        assertEq(r, 0.75e18);
        _poke(op);
        assertEq(_deposit(op), 10_000e18 - 4 * 100 * r);
    }

    function test_charge_kStep_appliesFromNextEpoch() public {
        address op = _onboard("op", 0, 10_000e18);
        _warpEpochs(1);

        vm.prank(admin);
        registry.scaleK(12_000, e0 + 1);
        assertEq(registry.k(), 1.2e9);
        assertEq(registry.currentRate(), RATE0, "the current epoch keeps the old k");
        assertEq(registry.cumulativeRate(e0 + 2) - registry.cumulativeRate(e0 + 1), 1.2e18, "next epoch at the new k");

        _warpEpochs(2);
        vm.expectEmit(true, false, false, true, address(registry));
        emit OperatorRegistry.Charged(op, 100 * (1e18 + 2 * 1.2e18), e0 + 3);
        _poke(op);
    }

    function test_charge_supplyChangeFromBurns() public {
        address a = _onboard("a", 0, 10_000e18);
        address b = _onboard("b", 200, 10_000e18);

        // e0+1: a's settle appends e0+1 at the genesis supply, then burns.
        _warpEpochs(1);
        uint256 r1 = _liveRate();
        _poke(a);
        assertEq(r1, RATE0);
        assertEq(token.totalSupply(), SUPPLY0 - 100 * r1);

        // e0+2: appended at the supply after a's first burn.
        _warpEpochs(1);
        uint256 r2 = _liveRate();
        _poke(a);
        assertLt(r2, r1);

        // A holder burn between epochs lowers the next epoch's rate.
        vm.prank(admin);
        token.burn(100_000_000e18);

        _warpEpochs(1);
        uint256 r3 = _liveRate();
        assertEq(registry.currentRate(), r3);

        vm.expectEmit(true, false, false, true, address(registry));
        emit OperatorRegistry.Charged(b, 200 * (r1 + r2 + r3), e0 + 3);
        _poke(b);

        assertEq(registry.cumulativeRate(e0 + 1) - registry.cumulativeRate(e0), r1);
        assertEq(registry.cumulativeRate(e0 + 2) - registry.cumulativeRate(e0 + 1), r2);
        assertEq(registry.cumulativeRate(e0 + 3) - registry.cumulativeRate(e0 + 2), r3);

        _poke(a);
        assertEq(_deposit(a), 10_000e18 - 100 * (r1 + r2 + r3));
        assertEq(_deposit(b), 10_000e18 - 200 * (r1 + r2 + r3));
    }

    /// @notice Charge = Σ d × rate(e) for a run whose declarations, k steps
    ///         and supply all move, checked against a model the test keeps
    ///         itself: each epoch's rate is `k × supply / 1e18` at its first
    ///         touch.
    function testFuzz_charge_matchesSumOfDTimesRate(uint256 seed) public {
        address op = _onboard("op", 0, 500_000e18);
        address other = _onboard("other", 0, 500_000e18);
        uint256 expected;
        uint256 d = 100;

        for (uint256 i = 1; i <= 12; i++) {
            _warpEpochs(1);
            uint256 s = uint256(keccak256(abi.encode(seed, i)));
            // Touch the index first (the other operator settles), so this
            // epoch's rate is the live rate before anything below moves it.
            uint256 r = _liveRate();
            _poke(other);
            expected += d * r;

            if (s & 1 == 1) {
                // A declaration applies from the next epoch.
                uint256 mbps = bound(s >> 8, 0, 2000);
                _declare(op, mbps);
                d = mbps > 100 ? mbps : 100;
            }
            if (s & 2 == 2) {
                vm.prank(admin);
                registry.scaleK(bound(s >> 32, 5000, 12_000), _ep());
            }
            if (s & 4 == 4) {
                uint256 burn = bound(s >> 64, 0, token.balanceOf(admin) / 20);
                vm.prank(admin);
                token.burn(burn);
            }
        }
        _poke(op);
        // `_poke` itself charges the last epoch at its appended rate, which
        // `other`'s settle fixed above.
        assertEq(_deposit(op), 500_000e18 - expected);
    }

    // -----------------------------------------------------------------
    // Lapse
    // -----------------------------------------------------------------

    /// @notice The lapse epoch the binary search finds, and the settlement it
    ///         drives, agree with a linear scan over `cumulativeRate`.
    function testFuzz_lapseEpoch_matchesBruteForce(uint256 mbps, uint256 depositSeed, uint256 skip, uint256 burnMask)
        public
    {
        LapseCase memory c;
        c.mbps = bound(mbps, 0, 100_000);
        c.d = c.mbps > 100 ? c.mbps : 100;
        c.dep = bound(depositSeed, c.d * RATE0, c.d * RATE0 * 40);
        c.op = makeAddr("fuzz-op");

        vm.prank(admin);
        token.transfer(c.op, c.dep);
        vm.startPrank(c.op);
        token.approve(address(registry), c.dep);
        registry.declareMbps(c.mbps);
        registry.fund(c.op, c.dep);
        registry.registerNode(_nodeId(c.op), hex"", "", TERMS_HASH);
        vm.stopPrank();
        c.p = _ep();
        assertEq(registry.participatingSince(c.op), c.p + 1);

        _idleWithBurns(uint64(bound(skip, 1, 60)), burnMask);
        c.cur = _ep();
        _scanLapse(c);

        for (uint64 e = c.p; e <= c.cur; e++) {
            bool want = e > c.p && (c.lapse == 0 || e < c.lapse);
            assertEq(registry.isParticipating(c.op, e), want, "isParticipating vs scan");
        }
        assertEq(registry.projectedDeposit(c.op), c.dep - c.charge, "projectedDeposit vs scan");
        assertEq(registry.participatingSince(c.op), c.lapse == 0 ? c.p + 1 : 0);

        uint256 supplyBefore = token.totalSupply();
        if (c.lapse != 0) {
            vm.expectEmit(true, false, false, true, address(registry));
            emit OperatorRegistry.Lapsed(c.op, c.lapse);
        }
        if (c.charge != 0) {
            vm.expectEmit(true, false, false, true, address(registry));
            emit OperatorRegistry.Charged(c.op, c.charge, c.end);
        }
        vm.prank(c.op);
        registry.declareMbps(c.mbps);

        (uint256 left, uint64 paidThrough) = registry.depositOf(c.op);
        assertEq(left, c.dep - c.charge, "settled deposit vs scan");
        assertEq(paidThrough, c.cur);
        assertEq(supplyBefore - token.totalSupply(), c.charge, "burned vs scan");
        assertEq(registry.isActive(c.op), c.lapse == 0);
    }

    struct LapseCase {
        address op;
        uint256 mbps;
        uint256 d;
        uint256 dep;
        uint64 p;
        uint64 cur;
        uint64 lapse;
        uint64 end;
        uint256 charge;
    }

    /// @dev Advance `n` epochs. In the epochs `burnMask` selects, a holder
    ///      burns 2% of its balance and the index is touched, so those epochs
    ///      append at a lower supply.
    function _idleWithBurns(uint64 n, uint256 burnMask) internal {
        for (uint64 i = 1; i <= n; i++) {
            _warpEpochs(1);
            if ((burnMask >> (i % 256)) & 1 == 1) {
                vm.startPrank(admin);
                token.burn(token.balanceOf(admin) / 50);
                registry.declareMbps(0); // appends the epoch
                vm.stopPrank();
            }
        }
    }

    /// @dev The naive lapse: the first epoch after `p` whose cumulative
    ///      charge exceeds the deposit, found by a linear scan.
    function _scanLapse(LapseCase memory c) internal view {
        uint256 base = registry.cumulativeRate(c.p);
        for (uint64 e = c.p + 1; e <= c.cur; e++) {
            if (c.d * (registry.cumulativeRate(e) - base) > c.dep) {
                c.lapse = e;
                break;
            }
        }
        c.end = c.lapse == 0 ? c.cur : c.lapse - 1;
        c.charge = c.d * (registry.cumulativeRate(c.end) - base);
    }

    /// @notice A `k` raise mid-run applies from the next epoch, so it moves
    ///         the lapse earlier; the views and the settlement agree with a
    ///         scan over the index.
    function test_lapse_kRaiseMidRunMovesLapseEarlier() public {
        address op = _onboard("op", 0, 1000e18);
        _warpEpochs(2);
        // 100 TOKEN an epoch covers e0+1 .. e0+10.
        assertTrue(registry.isParticipating(op, e0 + 10));
        assertFalse(registry.isParticipating(op, e0 + 11));

        vm.prank(admin);
        registry.scaleK(12_000, e0 + 2);
        // e0+1 and e0+2 cost 100 each; from e0+3 an epoch costs 120, so the
        // 800 left covers e0+3 .. e0+8.
        assertTrue(registry.isParticipating(op, e0 + 8));
        assertFalse(registry.isParticipating(op, e0 + 9));

        _warpEpochs(10);
        LapseCase memory c;
        c.op = op;
        c.d = 100;
        c.dep = 1000e18;
        c.p = e0;
        c.cur = _ep();
        _scanLapse(c);
        assertEq(c.lapse, e0 + 9, "scan agrees");
        for (uint64 e = e0 + 1; e <= c.cur; e++) {
            assertEq(registry.isParticipating(op, e), e < c.lapse, "isParticipating vs scan");
        }
        assertEq(registry.projectedDeposit(op), 80e18);

        vm.expectEmit(true, false, false, true, address(registry));
        emit OperatorRegistry.Lapsed(op, e0 + 9);
        vm.expectEmit(true, false, false, true, address(registry));
        emit OperatorRegistry.Charged(op, 920e18, e0 + 8);
        _poke(op);
        assertEq(_deposit(op), 80e18);
        assertEq(registry.participatingSince(op), 0);
    }

    /// @notice A deposit of exactly three epochs covers three epochs, and the
    ///         settlement long after charges all of it.
    function test_lapse_exactMultiEpochDeposit() public {
        address op = _onboard("op", 0, 300e18);
        assertTrue(registry.isParticipating(op, e0 + 3));
        assertFalse(registry.isParticipating(op, e0 + 4));

        _warpEpochs(10);
        assertEq(registry.projectedDeposit(op), 0);
        assertTrue(registry.isParticipating(op, e0 + 3), "unsettled: covered past epoch");
        assertEq(registry.participatingSince(op), 0);

        vm.expectEmit(true, false, false, true, address(registry));
        emit OperatorRegistry.Lapsed(op, e0 + 4);
        vm.expectEmit(true, false, false, true, address(registry));
        emit OperatorRegistry.Charged(op, 300e18, e0 + 3);
        _poke(op);
        assertEq(_deposit(op), 0);
    }

    /// @notice The views an operator reads before a settling call
    ///         (`projectedDeposit`, `participatingSince`, `isActive`) match
    ///         the state the settlement writes, after `k` steps and holder
    ///         burns, including both in the current epoch before anything
    ///         appends it.
    function testFuzz_views_matchSettlement(
        uint256 mbps,
        uint256 depositSeed,
        uint256 skip,
        uint256 burnMask,
        uint256 bpsSeed,
        bool burnNow,
        bool stepNow
    ) public {
        uint256 m = bound(mbps, 0, 10_000);
        uint256 d = m > 100 ? m : 100;
        uint256 dep = bound(depositSeed, d * RATE0, d * RATE0 * 30);
        address op = makeAddr("views-op");
        vm.prank(admin);
        token.transfer(op, dep);
        vm.startPrank(op);
        token.approve(address(registry), dep);
        registry.declareMbps(m);
        registry.fund(op, dep);
        registry.registerNode(_nodeId(op), hex"", "", TERMS_HASH);
        vm.stopPrank();

        _idleWithBurns(uint64(bound(skip, 1, 40)), burnMask);
        if (stepNow) {
            vm.prank(admin);
            registry.scaleK(bound(bpsSeed, 5000, 12_000), _ep());
        }
        if (burnNow) {
            // A holder burn with no touch after it: the current epoch is
            // projected and appended at the lower supply.
            vm.startPrank(admin);
            token.burn(token.balanceOf(admin) / 50);
            vm.stopPrank();
        }

        uint256 projected = registry.projectedDeposit(op);
        uint64 since = registry.participatingSince(op);
        bool active = registry.isActive(op);

        _poke(op);
        (uint256 settled, uint64 paidThrough) = registry.depositOf(op);
        assertEq(settled, projected, "settled deposit vs projectedDeposit");
        assertEq(paidThrough, _ep());
        assertEq(registry.participatingSince(op), since, "run vs participatingSince");
        assertEq(registry.isActive(op), active, "run vs isActive");
    }

    function test_lapse_isSticky_fundRejoins() public {
        address op = _onboard("op", 0, 250e18);
        // e0+1 and e0+2 are covered; e0+3 is not.
        assertTrue(registry.isParticipating(op, e0 + 2));
        assertFalse(registry.isParticipating(op, e0 + 3));

        _warpEpochs(5);
        assertEq(registry.participatingSince(op), 0, "an unsettled lapse already reads as out");
        assertTrue(registry.isParticipating(op, e0 + 1), "unsettled: covered past epoch");
        assertTrue(registry.isParticipating(op, e0 + 2), "unsettled: covered past epoch");
        assertFalse(registry.isParticipating(op, e0 + 3));
        assertEq(registry.projectedDeposit(op), 50e18);

        vm.expectEmit(true, false, false, true, address(registry));
        emit OperatorRegistry.Lapsed(op, e0 + 3);
        _poke(op);
        assertEq(_deposit(op), 50e18, "lapsed epochs are not charged");

        _warpEpochs(3);
        assertEq(registry.projectedDeposit(op), 50e18);
        assertFalse(registry.isActive(op));
        _poke(op);
        assertEq(_deposit(op), 50e18, "a lapse is sticky");
        assertEq(registry.floorMbps(op), 0);

        uint64 now_ = _ep();
        vm.expectEmit(true, false, false, true, address(registry));
        emit OperatorRegistry.Joined(op, now_ + 1, 100);
        _fund(op, 100e18);
        assertEq(registry.participatingSince(op), now_ + 1);
        assertFalse(registry.isParticipating(op, now_));
        assertTrue(registry.isParticipating(op, now_ + 1));
    }

    function test_lapse_fundShortOfOneEpochStaysOut() public {
        address op = _onboard("op", 0, 150e18);
        _warpEpochs(3);
        _poke(op);
        assertEq(_deposit(op), 50e18);
        _fund(op, 49e18);
        assertEq(registry.participatingSince(op), 0);
        assertEq(_deposit(op), 99e18);
    }

    function test_rejoin_afterLapseWhenRateFalls() public {
        address op = _onboard("op", 0, 250e18);
        _warpEpochs(1);
        _poke(op);
        _warpEpochs(1);
        _poke(op);
        _warpEpochs(1);
        _poke(op); // lapses at e0+3 with about 50 TOKEN left
        uint256 left = _deposit(op);
        uint256 charged = 100 * (registry.cumulativeRate(e0 + 2) - registry.cumulativeRate(e0));
        assertEq(left, 250e18 - charged);
        assertEq(registry.participatingSince(op), 0);

        vm.expectRevert(abi.encodeWithSelector(OperatorRegistry.InsufficientDeposit.selector, 100 * _liveRate(), left));
        vm.prank(op);
        registry.rejoin();

        // A holder burn of 60% of the supply cuts the rate below 0.5 TOKEN.
        vm.prank(admin);
        token.burn(600_000_000e18);

        vm.expectEmit(true, false, false, true, address(registry));
        emit OperatorRegistry.Joined(op, e0 + 4, 100);
        vm.prank(op);
        registry.rejoin();
        assertEq(registry.participatingSince(op), e0 + 4);
    }

    function test_rejoin_revertsWhenNotRegisteredOrInRun() public {
        address stranger = _newOp("stranger");
        _fund(stranger, 1000e18);
        vm.prank(stranger);
        vm.expectRevert(OperatorRegistry.NodeNotActive.selector);
        registry.rejoin();

        address op = _onboard("op", 0, 1000e18);
        vm.prank(op);
        vm.expectRevert(OperatorRegistry.AlreadyParticipating.selector);
        registry.rejoin();

        _warpEpochs(1);
        vm.prank(op);
        vm.expectRevert(OperatorRegistry.AlreadyParticipating.selector);
        registry.rejoin();
    }

    // -----------------------------------------------------------------
    // Withdraw
    // -----------------------------------------------------------------

    function test_withdraw_partialAndEvent() public {
        address op = _onboard("op", 0, 1000e18);
        uint256 before = token.balanceOf(SINK);
        vm.expectEmit(true, true, false, true, address(registry));
        emit OperatorRegistry.Withdrawn(op, SINK, 300e18, 700e18);
        vm.prank(op);
        registry.withdraw(300e18, SINK);
        assertEq(token.balanceOf(SINK) - before, 300e18);
        assertEq(_deposit(op), 700e18);
    }

    function test_withdraw_maxWithdrawsEverything() public {
        address op = _onboard("op", 0, 1000e18);
        _warpEpochs(2);
        uint256 before = token.balanceOf(op);
        vm.prank(op);
        registry.withdraw(type(uint256).max, op);
        assertEq(token.balanceOf(op) - before, 800e18, "the run's epochs are charged first");
        assertEq(_deposit(op), 0);
        assertEq(token.balanceOf(address(registry)), 0);
    }

    function test_withdraw_cannotEscapeCurrentEpochCharge() public {
        address op = _onboard("op", 0, 1000e18);
        _warpEpochs(1);
        vm.prank(op);
        vm.expectRevert(abi.encodeWithSelector(OperatorRegistry.InsufficientDeposit.selector, 1000e18, 900e18));
        registry.withdraw(1000e18, op);
    }

    function test_withdraw_maxOnEmptyDepositReverts() public {
        address op = _onboard("op", 0, 100e18);
        _warpEpochs(3);
        assertEq(registry.projectedDeposit(op), 0);
        vm.prank(op);
        vm.expectRevert(OperatorRegistry.ZeroAmount.selector);
        registry.withdraw(type(uint256).max, op);

        address bare = _newOp("bare");
        vm.prank(bare);
        vm.expectRevert(OperatorRegistry.ZeroAmount.selector);
        registry.withdraw(type(uint256).max, bare);
    }

    function test_withdraw_revertsOnZeroAmountOrRecipient() public {
        address op = _onboard("op", 0, 1000e18);
        vm.startPrank(op);
        vm.expectRevert(OperatorRegistry.ZeroAmount.selector);
        registry.withdraw(0, op);
        vm.expectRevert(OperatorRegistry.ZeroAddress.selector);
        registry.withdraw(1, address(0));
        vm.stopPrank();
    }

    function test_withdraw_leavingShortEndsTheRunNow() public {
        address op = _onboard("op", 0, 1000e18);
        _warpEpochs(1);
        assertTrue(registry.isActive(op));

        // The settle charges e0+1, so 900 remains; 50 is short of e0+2.
        vm.expectEmit(true, false, false, true, address(registry));
        emit OperatorRegistry.Lapsed(op, e0 + 2);
        vm.prank(op);
        registry.withdraw(850e18, op);

        assertEq(registry.participatingSince(op), 0);
        assertEq(registry.floorMbps(op), 0);
        assertFalse(registry.isActive(op), "the weight ends at once");
        assertEq(registry.totalDeclaredMbpsAtEpoch(e0 + 1), 100, "the paid epoch keeps its total");
        assertEq(registry.totalDeclaredMbpsAtEpoch(e0 + 2), 0);
        assertEq(_deposit(op), 50e18);
        assertEq(registry.getParticipatingNodeCount(), 0, "the ended run leaves the list at once");

        _warpEpochs(1);
        uint256 supply = token.totalSupply();
        _poke(op);
        assertEq(token.totalSupply(), supply, "a later settlement charges nothing");
        assertEq(registry.totalDeclaredMbpsAtEpoch(e0 + 2), 0);
        assertEq(registry.totalDeclaredMbpsAtEpoch(e0 + 3), 0, "the total moves no further");
        assertEq(_deposit(op), 50e18);
        assertEq(registry.getParticipatingNodeCount(), 0);
    }

    /// @notice A run that has not started has paid nothing, so it does not
    ///         outlive the deposit it needs: neither the list every node pages
    ///         nor the capacity total keeps it.
    function test_withdraw_beforeFirstEpochLeavingShortEndsRun() public {
        address op = _onboard("op", 500, 1000e18);
        assertEq(registry.getParticipatingNodeCount(), 1);
        assertEq(registry.totalDeclaredMbpsAtEpoch(e0 + 1), 500);

        vm.expectEmit(true, false, false, true, address(registry));
        emit OperatorRegistry.Left(op, e0);
        vm.expectEmit(true, true, false, true, address(registry));
        emit OperatorRegistry.Withdrawn(op, op, 500e18 + 1, 500e18 - 1);
        vm.prank(op);
        registry.withdraw(500e18 + 1, op);

        assertEq(registry.getParticipatingNodeCount(), 0);
        assertEq(registry.totalDeclaredMbpsAtEpoch(e0 + 1), 0);
        assertEq(registry.participatingSince(op), 0);
        assertEq(registry.floorMbps(op), 0);
        assertTrue(registry.isRegistered(op));

        _warpEpochs(1);
        assertFalse(registry.isActive(op));
        registry.poke(op);
        assertEq(_deposit(op), 500e18 - 1, "no charge");
        assertEq(registry.totalDeclaredMbpsAtEpoch(e0 + 2), 0, "the capacity leaves once");
    }

    function test_withdraw_beforeFirstEpochLeavingOneEpochKeepsRun() public {
        address op = _onboard("op", 500, 1000e18);
        vm.prank(op);
        registry.withdraw(500e18, op);
        assertEq(registry.participatingSince(op), e0 + 1);
        assertEq(registry.getParticipatingNodeCount(), 1);
        assertEq(registry.totalDeclaredMbpsAtEpoch(e0 + 1), 500);
        _warpEpochs(1);
        assertTrue(registry.isActive(op));
    }

    /// @notice The run pays the floor it joined at, so a later raise of the
    ///         floor does not end it.
    function test_withdraw_beforeFirstEpochUsesTheFloorOfTheRun() public {
        address op = _onboard("op", 0, 1000e18);
        vm.prank(admin);
        registry.setMinDeclaredMbps(500);
        vm.prank(op);
        registry.withdraw(800e18, op); // 200 left covers 100 Mbps, not 500
        assertEq(registry.participatingSince(op), e0 + 1);
        assertEq(registry.getParticipatingNodeCount(), 1);
    }

    /// @notice Coverage is priced at the rate the first epoch will burn at,
    ///         not at the current epoch's stored rate.
    function test_withdraw_beforeFirstEpochUsesTheNextEpochsRate() public {
        _warpEpochs(1);
        address op = _onboard("op", 0, 1000e18);
        uint64 e = _ep();
        vm.prank(admin);
        registry.scaleK(12_000, e);
        vm.prank(op);
        registry.withdraw(890e18, op); // 110 left, the next epoch costs 120
        assertEq(registry.participatingSince(op), 0);
        assertEq(registry.getParticipatingNodeCount(), 0);
    }

    function test_withdraw_endedPendingRunRejoinsByFund() public {
        address op = _onboard("op", 0, 1000e18);
        vm.prank(op);
        registry.withdraw(type(uint256).max, op);
        assertEq(registry.getParticipatingNodeCount(), 0);
        _fund(op, 100e18);
        assertEq(registry.participatingSince(op), e0 + 1);
        assertEq(registry.getParticipatingNodeCount(), 1);
        assertEq(registry.totalDeclaredMbpsAtEpoch(e0 + 1), 100);
    }

    /// @notice One deposit cycled through many addresses in one epoch leaves
    ///         no row and no capacity behind.
    function test_withdraw_cycledDepositLeavesNoRows() public {
        for (uint256 i = 0; i < 5; i++) {
            address op = _onboard(string.concat("sybil", vm.toString(i)), 0, 100e18);
            assertEq(registry.getParticipatingNodeCount(), 1);
            vm.prank(op);
            registry.withdraw(type(uint256).max, op);
        }
        assertEq(registry.getParticipatingNodeCount(), 0);
        assertEq(registry.totalDeclaredMbpsAtEpoch(e0 + 1), 0);
    }

    function test_withdraw_startedRunLeavingOneEpochKeepsTheRun() public {
        address op = _onboard("op", 0, 1000e18);
        _warpEpochs(1);
        vm.recordLogs();
        // The settle charges e0+1, so 900 remains; 100 covers e0+2 exactly.
        vm.prank(op);
        registry.withdraw(800e18, op);
        assertEq(registry.participatingSince(op), e0 + 1);
        assertEq(registry.totalDeclaredMbpsAtEpoch(e0 + 2), 100);
        Vm.Log[] memory logs = vm.getRecordedLogs();
        for (uint256 i = 0; i < logs.length; i++) {
            assertTrue(logs[i].topics[0] != OperatorRegistry.Lapsed.selector, "a covered run does not lapse");
        }
    }

    /// @dev Settle `x` one epoch on and return the network total for the
    ///      epoch it settled into.
    function _totalAfterSettle(address x) internal returns (uint256 total) {
        uint64 e = _ep();
        _warpEpochs(1);
        address[] memory ops = new address[](1);
        ops[0] = x;
        registry.poke(ops);
        total = registry.totalDeclaredMbpsAtEpoch(e + 1);
    }

    function test_total_excludesAnUncoveredRaise() public {
        address x = _onboard("x", 0, 100e18);
        uint256 required = 1_000_000 * _liveRate();
        vm.prank(x);
        vm.expectRevert(abi.encodeWithSelector(OperatorRegistry.InsufficientDeposit.selector, required, 100e18));
        registry.declareMbps(1_000_000);
        assertEq(_totalAfterSettle(x), 100, "the total counts only the paid floor");
        assertEq(registry.participatingSince(x), e0 + 1, "the floor run is paid");
    }

    function test_total_excludesAJoinWithdrawnInTheSameEpoch() public {
        address x = _onboard("x", 1_000_000, 1_000_000e18);
        assertEq(registry.totalDeclaredMbpsAtEpoch(e0 + 1), 1_000_000);
        uint256 supply = token.totalSupply();
        vm.expectEmit(true, false, false, true, address(registry));
        emit OperatorRegistry.Left(x, e0);
        vm.prank(x);
        registry.withdraw(type(uint256).max, x);
        assertEq(registry.totalDeclaredMbpsAtEpoch(e0 + 1), 0);
        assertEq(_totalAfterSettle(x), 0, "the total counts no unpaid capacity");
        assertEq(registry.participatingSince(x), 0);
        assertEq(token.totalSupply(), supply, "nothing burned");
    }

    /// @notice The loop `declareMbps(0)`, `rejoin()`, raise, once per epoch,
    ///         cannot hold capacity it does not pay for: each raise reverts,
    ///         so the total keeps only the floor the deposit pays.
    function test_total_uncoveredRaiseLoopKeepsOnlyTheFloor() public {
        _onboard("v1", 1000, 100_000e18);
        _onboard("v2", 1000, 100_000e18);
        address x = _onboard("x", 0, 1000e18);
        for (uint256 i = 0; i < 4; i++) {
            _declare(x, 0);
            vm.prank(x);
            vm.expectRevert(OperatorRegistry.AlreadyParticipating.selector);
            registry.rejoin();
            vm.prank(x);
            vm.expectPartialRevert(OperatorRegistry.InsufficientDeposit.selector);
            registry.declareMbps(1_000_000);
            assertEq(registry.totalDeclaredMbpsAtEpoch(_ep() + 1), 2100);
            uint256 supply = token.totalSupply();
            _warpEpochs(1);
            _poke(x);
            assertTrue(registry.isActive(x));
            assertEq(registry.totalDeclaredMbpsAtEpoch(_ep()), 2100);
            assertGt(supply - token.totalSupply(), 0, "x pays for its floor");
        }
    }

    // -----------------------------------------------------------------
    // Deregister and origins
    // -----------------------------------------------------------------

    function test_deregister_endsRun_depositWithdrawable() public {
        address op = _onboard("op", 0, 1000e18);
        _warpEpochs(2);

        vm.expectEmit(true, false, false, true, address(registry));
        emit OperatorRegistry.Charged(op, 200e18, e0 + 2);
        vm.expectEmit(true, false, false, true, address(registry));
        emit OperatorRegistry.Left(op, e0 + 2);
        vm.expectEmit(true, false, false, false, address(registry));
        emit OperatorRegistry.NodeDeregistered(_nodeId(op));
        vm.prank(op);
        registry.deregisterNode();

        assertFalse(registry.isRegistered(op));
        assertEq(registry.participatingSince(op), 0);
        assertEq(registry.floorMbps(op), 0);
        assertEq(registry.getParticipatingNodeCount(), 0);

        _warpEpochs(4);
        assertEq(registry.projectedDeposit(op), 800e18, "no charge after leaving");
        uint256 before = token.balanceOf(op);
        vm.prank(op);
        registry.withdraw(type(uint256).max, op);
        assertEq(token.balanceOf(op) - before, 800e18);
    }

    function test_deregister_revertsWhenNotRegistered() public {
        address op = _newOp("op");
        vm.prank(op);
        vm.expectRevert(OperatorRegistry.NodeNotActive.selector);
        registry.deregisterNode();
    }

    function test_reRegister_restartsRunFromNextEpoch() public {
        address op = _onboard("op", 0, 1000e18);
        _warpEpochs(2);
        vm.prank(op);
        registry.deregisterNode();
        _warpEpochs(1);
        _register(op);
        assertEq(registry.participatingSince(op), e0 + 4);
        assertEq(_deposit(op), 800e18);
    }

    function test_origin_registersWithoutDeposit_neverParticipates() public {
        address origin = _onboard("origin", 0, 0);
        assertTrue(registry.isRegistered(origin));
        assertEq(registry.participatingSince(origin), 0);

        _warpEpochs(3);
        assertFalse(registry.isActive(origin));
        assertFalse(registry.isParticipating(origin, e0 + 1));
        assertEq(registry.declaredMbpsAtEpoch(origin, _ep()), 0);
        assertEq(registry.projectedDeposit(origin), 0);

        // A registration costs only gas, so it stays off the paged list; a
        // reader that knows the address reads its row.
        assertEq(registry.getParticipatingNodeCount(), 0);
        (OperatorRegistry.NodeInfo[] memory page,,,) = registry.getParticipatingNodes(0, 10);
        assertEq(page.length, 0);
        OperatorRegistry.NodeInfo memory info = registry.getNodeByAddress(origin);
        assertTrue(info.active);
        assertEq(info.nodeId, _nodeId(origin));
    }

    function test_getParticipatingNodes_pagesAndFlags() public {
        address a = _onboard("a", 0, 1000e18);
        _onboard("origin", 0, 0);
        _warpEpochs(1);
        address b = _onboard("b", 0, 150e18); // runs e0+2 only, lapses at e0+3
        _warpEpochs(2);
        address c = _onboard("c", 0, 1000e18); // starts at e0+4

        OperatorRegistry.NodeInfo[] memory page;
        bool[] memory active;
        uint64[] memory since;
        uint64[] memory bound;
        assertEq(registry.getParticipatingNodeCount(), 3, "the origin is not listed");
        (page, active, since, bound) = registry.getParticipatingNodes(0, 10);
        assertEq(page.length, 3);
        assertEq(active.length, 3);
        assertEq(since.length, 3);
        assertEq(bound.length, 3);

        assertEq(page[0].ethAddress, a);
        assertEq(page[0].nodeId, _nodeId(a));
        assertTrue(active[0]);
        assertEq(since[0], e0 + 1);
        assertEq(bound[0], e0);

        assertEq(page[1].ethAddress, b);
        assertFalse(active[1], "an unsettled lapse stays listed, flagged inactive");
        assertEq(since[1], 0, "an unsettled lapse reads as no run");
        assertEq(bound[1], e0 + 1);

        assertEq(page[2].ethAddress, c);
        assertFalse(active[2], "a run that starts next epoch is not active");
        assertEq(since[2], e0 + 4);

        for (uint256 i = 0; i < 3; i++) {
            address op = page[i].ethAddress;
            assertEq(active[i], registry.isActive(op));
            assertEq(since[i], registry.participatingSince(op));
            assertEq(bound[i], registry.nodeIdBoundEpoch(op));
        }

        (page, active, since, bound) = registry.getParticipatingNodes(1, 1);
        assertEq(page.length, 1);
        assertEq(page[0].ethAddress, b);
        assertEq(bound.length, 1);
        (page, active, since, bound) = registry.getParticipatingNodes(2, 10);
        assertEq(page.length, 1, "limit clamps to the tail");
        (page, active, since, bound) = registry.getParticipatingNodes(3, 10);
        assertEq(page.length, 0);
        assertEq(since.length, 0);
        (page, active, since, bound) = registry.getParticipatingNodes(0, 0);
        assertEq(page.length, 0);
        (page,,,) = registry.getParticipatingNodes(type(uint256).max, type(uint256).max);
        assertEq(page.length, 0);

        // Removing the first swaps the last into its slot.
        vm.prank(a);
        registry.deregisterNode();
        (page,,, bound) = registry.getParticipatingNodes(0, 10);
        assertEq(page.length, 2);
        assertEq(page[0].ethAddress, c);
        assertEq(page[1].ethAddress, b);
        assertEq(bound[1], e0 + 1);
    }

    /// @notice `getNodesByAddress` answers in input order, one row per address
    ///         named, each equal to the single-address reads. An address that
    ///         never registered reads as the zero record.
    function test_getNodesByAddress_matchesTheSingleReads() public {
        address origin = _onboard("origin", 0, 0);
        _warpEpochs(1);
        address runs = _onboard("runs", 0, 1000e18);
        address gone = _onboard("gone", 0, 0);
        vm.prank(gone);
        registry.deregisterNode();
        address[] memory ops = new address[](5);
        ops[0] = runs;
        ops[1] = makeAddr("never registered");
        ops[2] = origin;
        ops[3] = gone;
        ops[4] = runs;

        (OperatorRegistry.NodeInfo[] memory nodes, uint64[] memory bound) = registry.getNodesByAddress(ops);
        assertEq(nodes.length, 5);
        assertEq(bound.length, 5);
        for (uint256 i = 0; i < 5; i++) {
            assertEq(abi.encode(nodes[i]), abi.encode(registry.getNodeByAddress(ops[i])));
            assertEq(bound[i], registry.nodeIdBoundEpoch(ops[i]));
        }
        assertEq(nodes[0].nodeId, _nodeId(runs));
        assertEq(bound[0], e0 + 1);
        assertEq(nodes[1].ethAddress, address(0));
        assertFalse(nodes[1].active);
        assertEq(nodes[2].nodeId, _nodeId(origin));
        assertTrue(nodes[2].active);
        assertEq(bound[2], e0);
        assertFalse(nodes[3].active);

        (nodes, bound) = registry.getNodesByAddress(new address[](0));
        assertEq(nodes.length, 0);
        assertEq(bound.length, 0);
    }

    /// @notice A node's full batch of operators with the largest rows, read
    ///         cold, stays below 10M gas, well inside the 50M an RPC provider
    ///         commonly allows one `eth_call`. `nodePage` is the node's batch
    ///         (`PAGE_SIZE` in `crates/node/src/dht/operator_registry.rs`).
    function test_getNodesByAddress_fullBatchGas() public {
        uint256 nodePage = 100;
        bytes memory multiaddrs = new bytes(registry.MAX_MULTIADDR_SIZE());
        for (uint256 i = 0; i < multiaddrs.length; i++) {
            multiaddrs[i] = 0xff;
        }
        address[] memory ops = new address[](nodePage);
        for (uint256 i = 0; i < nodePage; i++) {
            ops[i] = address(uint160(0x10000 + i));
            vm.prank(ops[i]);
            registry.registerNode(_nodeId(ops[i]), multiaddrs, "0123456789abcdef", TERMS_HASH);
        }

        vm.cool(address(registry));
        uint256 g = gasleft();
        (OperatorRegistry.NodeInfo[] memory nodes,) = registry.getNodesByAddress(ops);
        g -= gasleft();
        emit log_named_uint("getNodesByAddress: gas of a full batch", g);
        assertEq(nodes[nodePage - 1].multiaddrs.length, multiaddrs.length);
        assertLt(g, 10_000_000);
    }

    /// @notice Membership follows the run through a join, a settled lapse and
    ///         a deregistration.
    function test_getParticipatingNodes_followsTheRun() public {
        address op = _newOp("op");
        _register(op);
        assertEq(registry.getParticipatingNodeCount(), 0, "registered, no deposit");
        vm.prank(admin);
        registry.fund(op, 100e18);
        assertEq(registry.getParticipatingNodeCount(), 0, "a third-party fund starts no run");
        vm.prank(op);
        registry.rejoin();
        assertEq(registry.getParticipatingNodeCount(), 1, "rejoin");
        _fund(op, 1e18);
        assertEq(registry.getParticipatingNodeCount(), 1, "a top-up adds no second row");

        _warpEpochs(3);
        registry.poke(op);
        assertEq(registry.getParticipatingNodeCount(), 0, "a settled lapse");
        _fund(op, 1000e18);
        assertEq(registry.getParticipatingNodeCount(), 1, "a fund from the operator");

        vm.prank(op);
        registry.deregisterNode();
        assertEq(registry.getParticipatingNodeCount(), 0, "deregister");
        _register(op);
        assertEq(registry.getParticipatingNodeCount(), 1, "register with a deposit");
    }

    // -----------------------------------------------------------------
    // declareMbps and declaredMbpsAtEpoch
    // -----------------------------------------------------------------

    function test_declaredMbpsAtEpoch_followsNextEpochRule() public {
        address op = _onboard("op", 300, 100_000e18);
        assertEq(registry.declaredMbpsAtEpoch(op, e0), 0);
        assertEq(registry.declaredMbpsAtEpoch(op, e0 + 1), 300);

        _warpEpochs(2);
        vm.expectEmit(true, false, false, true, address(registry));
        emit OperatorRegistry.EffectiveMbpsUpdated(op, e0 + 3, 500);
        vm.expectEmit(true, false, false, true, address(registry));
        emit OperatorRegistry.MbpsDeclared(op, 300, 500);
        _declare(op, 500);
        assertEq(registry.declaredMbpsAtEpoch(op, e0 + 2), 300, "the current epoch keeps its value");
        assertEq(registry.declaredMbpsAtEpoch(op, e0 + 3), 500);
        assertEq(registry.declaredMbpsAtEpoch(op, e0 + 10), 500);

        _warpEpochs(2);
        _declare(op, 50);
        assertEq(registry.declaredMbps(op), 50);
        assertEq(registry.effectiveMbps(op), 100, "the floor binds");
        assertEq(registry.declaredMbpsAtEpoch(op, e0 + 4), 500);
        assertEq(registry.declaredMbpsAtEpoch(op, e0 + 5), 100);

        // Charges follow: 300 (e0+1..e0+2) + 500 (e0+3..e0+4) + 100 (e0+5).
        _warpEpochs(1);
        _poke(op);
        uint256 charged = 300 * (registry.cumulativeRate(e0 + 2) - registry.cumulativeRate(e0)) + 500
            * (registry.cumulativeRate(e0 + 4) - registry.cumulativeRate(e0 + 2)) + 100
            * (registry.cumulativeRate(e0 + 5) - registry.cumulativeRate(e0 + 4));
        assertEq(_deposit(op), 100_000e18 - charged);
    }

    function test_declareMbps_outsideRunRecordsNothing() public {
        address op = _newOp("op");
        _declare(op, 400);
        assertEq(registry.declaredMbps(op), 400);
        assertEq(registry.effectiveMbps(op), 400);
        assertEq(registry.declaredMbpsAtEpoch(op, e0 + 1), 0);
        _declare(op, 0);
        assertEq(registry.effectiveMbps(op), 100, "a join would take the live floor");
    }

    function test_declareMbps_revertsAboveCeiling() public {
        address op = _newOp("op");
        vm.prank(op);
        vm.expectRevert(abi.encodeWithSelector(OperatorRegistry.DeclaredMbpsTooHigh.selector, 1_000_001, 1_000_000));
        registry.declareMbps(1_000_001);
        _declare(op, 1_000_000);
    }

    function test_declareMbps_inJoinEpochReplacesPendingValue() public {
        address op = _onboard("op", 0, 100_000e18);
        _declare(op, 700);
        assertEq(registry.declaredMbpsAtEpoch(op, e0 + 1), 700);
        _warpEpochs(1);
        _poke(op);
        assertEq(_deposit(op), 100_000e18 - 700e18);
    }

    function test_declareMbps_raiseBeyondDepositReverts() public {
        address op = _onboard("op", 0, 1000e18);
        uint256 required = 5000 * _liveRate();
        vm.prank(op);
        vm.expectRevert(abi.encodeWithSelector(OperatorRegistry.InsufficientDeposit.selector, required, 1000e18));
        registry.declareMbps(5000);
        assertEq(registry.declaredMbps(op), 0);
        assertEq(registry.declaredMbpsAtEpoch(op, e0 + 1), 100);
        assertEq(registry.totalDeclaredMbpsAtEpoch(e0 + 1), 100);

        // A started run checks the deposit left after the current epoch.
        _warpEpochs(1);
        required = 1000 * _liveRate();
        vm.prank(op);
        vm.expectRevert(abi.encodeWithSelector(OperatorRegistry.InsufficientDeposit.selector, required, 900e18));
        registry.declareMbps(1000);
    }

    /// @notice Only a raise of the capacity paid for needs cover: a higher
    ///         figure that stays under the floor, and a figure under the old
    ///         floor that a floor cut leaves above the new one, both go
    ///         through on a deposit short of the next epoch.
    function test_declareMbps_raiseUnderTheOldEffectiveNeedsNoCover() public {
        // Joins at the 100 floor; the charge for e0+1 leaves 50, short of e0+2.
        address op = _onboard("op", 0, 150e18);
        _warpEpochs(1);
        _declare(op, 50);
        assertEq(registry.declaredMbps(op), 50);
        assertEq(registry.declaredMbpsAtEpoch(op, e0 + 2), 100);

        // Joins at a 500 floor; the minimum then falls to 100. Declaring 300
        // lowers the floor and cuts what the run pays from 500 to 300.
        vm.prank(admin);
        registry.setMinDeclaredMbps(500);
        address cut = _onboard("cut", 0, 600e18);
        vm.prank(admin);
        registry.setMinDeclaredMbps(100);
        _warpEpochs(1);
        _declare(cut, 300);
        assertEq(registry.floorMbps(cut), 100);
        assertEq(registry.declaredMbpsAtEpoch(cut, _ep() + 1), 300);
    }

    function test_declareMbps_coveredRaiseAndCutStillWork() public {
        address op = _onboard("op", 0, 1000e18);
        _declare(op, 1000);
        assertEq(registry.totalDeclaredMbpsAtEpoch(e0 + 1), 1000, "a deposit of exactly one epoch covers");
        _declare(op, 0);
        assertEq(registry.totalDeclaredMbpsAtEpoch(e0 + 1), 100);

        // A cut needs no cover: charges left this run short of its next epoch.
        address short = _onboard("short", 500, 600e18);
        _warpEpochs(1);
        _declare(short, 200);
        assertEq(registry.declaredMbpsAtEpoch(short, e0 + 2), 200);

        // Without a run a raise records the declaration; a join checks it.
        address idle = _newOp("idle");
        _declare(idle, 5000);
        assertEq(registry.declaredMbps(idle), 5000);
    }

    // -----------------------------------------------------------------
    // Participation views across past, current and future epochs
    // -----------------------------------------------------------------

    function test_isParticipating_pastCurrentFuture() public {
        address op = _onboard("op", 0, 350e18);
        // Run: e0+1, e0+2, e0+3; lapse at e0+4.
        assertFalse(registry.isParticipating(op, e0 - 1));
        assertFalse(registry.isParticipating(op, e0));
        assertTrue(registry.isParticipating(op, e0 + 1));
        assertTrue(registry.isParticipating(op, e0 + 3));
        assertFalse(registry.isParticipating(op, e0 + 4));

        _warpEpochs(2);
        assertTrue(registry.isParticipating(op, e0 + 1), "past");
        assertTrue(registry.isParticipating(op, e0 + 2), "current");
        assertTrue(registry.isActive(op));
        assertTrue(registry.isParticipating(op, e0 + 3), "future");
        assertFalse(registry.isParticipating(op, e0 + 4), "future lapse");
        assertEq(registry.participatingSince(op), e0 + 1);

        _poke(op);
        assertTrue(registry.isParticipating(op, e0 + 1), "settled past");
        assertTrue(registry.isParticipating(op, e0 + 2), "settled current");
        assertTrue(registry.isParticipating(op, e0 + 3));
        assertFalse(registry.isParticipating(op, e0 + 4));
    }

    function test_participatingSince_unknownIsZero() public view {
        assertEq(registry.participatingSince(address(0xdead)), 0);
        assertFalse(registry.isParticipating(address(0xdead), e0));
    }

    // -----------------------------------------------------------------
    // scaleK
    // -----------------------------------------------------------------

    function test_scaleK_boundsAtFiftyAndOneTwentyPercent() public {
        vm.startPrank(admin);
        vm.expectRevert(abi.encodeWithSelector(OperatorRegistry.KStepOutOfBounds.selector, K * 4999 / 10_000, K));
        registry.scaleK(4999, e0);
        vm.expectRevert(abi.encodeWithSelector(OperatorRegistry.KStepOutOfBounds.selector, K * 12_001 / 10_000, K));
        registry.scaleK(12_001, e0);

        vm.expectEmit(true, false, false, true, address(registry));
        emit OperatorRegistry.KScaled(e0, K, K * 12_000 / 10_000);
        registry.scaleK(12_000, e0);
        vm.stopPrank();
        assertEq(registry.k(), 1.2e9);
    }

    function test_scaleK_halfIsAllowed() public {
        vm.prank(admin);
        registry.scaleK(5000, e0);
        assertEq(registry.k(), 0.5e9);
    }

    function test_scaleK_overlappingStepsShareTheEpochLimit() public {
        vm.startPrank(admin);
        registry.scaleK(12_000, e0); // 1.2 K
        vm.expectRevert(abi.encodeWithSelector(OperatorRegistry.KStepOutOfBounds.selector, 1_200_120_000, K));
        registry.scaleK(10_001, e0);

        registry.scaleK(5000, e0); // 0.6 K
        vm.expectRevert(abi.encodeWithSelector(OperatorRegistry.KStepOutOfBounds.selector, 499_980_000, K));
        registry.scaleK(8333, e0);
        registry.scaleK(8334, e0); // 0.50004 K
        assertEq(registry.k(), 500_040_000);
        vm.stopPrank();

        // The next epoch measures from k at its start.
        _warpEpochs(1);
        vm.prank(admin);
        registry.scaleK(5000, e0 + 1);
        assertEq(registry.k(), 250_020_000);
    }

    function test_scaleK_revertsOnWrongEpoch() public {
        vm.startPrank(admin);
        vm.expectRevert(abi.encodeWithSelector(OperatorRegistry.WrongEpoch.selector, e0 + 1, e0));
        registry.scaleK(10_000, e0 + 1);
        vm.expectRevert(abi.encodeWithSelector(OperatorRegistry.WrongEpoch.selector, e0 - 1, e0));
        registry.scaleK(10_000, e0 - 1);
        vm.stopPrank();
    }

    function test_scaleK_staleProposalCannotLandInALaterEpoch() public {
        _warpEpochs(1);
        vm.prank(admin);
        vm.expectRevert(abi.encodeWithSelector(OperatorRegistry.WrongEpoch.selector, e0, e0 + 1));
        registry.scaleK(12_000, e0);
    }

    function test_scaleK_neverReachesZero() public {
        OperatorRegistry tiny = new OperatorRegistry(token, admin, 1, TERMS_HASH);
        vm.prank(admin);
        vm.expectRevert(abi.encodeWithSelector(OperatorRegistry.KStepOutOfBounds.selector, 0, 1));
        tiny.scaleK(5000, e0);
        assertEq(tiny.k(), 1);
    }

    function test_scaleK_onlyGovernance() public {
        address op = _newOp("op");
        _expectMissingRole(op, registry.GOVERNANCE_ROLE());
        vm.prank(op);
        registry.scaleK(10_000, e0);
    }

    // -----------------------------------------------------------------
    // Floor: minDeclaredMbps
    // -----------------------------------------------------------------

    function testFuzz_floorRaise_leavesParticipatingChargeUnchanged(uint256 newMin, uint256 mbps) public {
        newMin = bound(newMin, 100, 1000);
        mbps = bound(mbps, 0, 2000);
        address a = _onboard("a", mbps, 100_000e18);
        address b = _onboard("b", 0, 100_000e18);
        uint256 dA = mbps > 100 ? mbps : 100;

        vm.prank(admin);
        registry.setMinDeclaredMbps(newMin);

        _warpEpochs(3);
        _poke(a);
        _poke(b);
        assertEq(_deposit(a), 100_000e18 - 3 * dA * RATE0, "a's charge unchanged");
        assertEq(_deposit(b), 100_000e18 - 3 * 100 * RATE0, "b's charge unchanged");
        assertEq(registry.floorMbps(a), 100);
        assertEq(registry.floorMbps(b), 100);
        assertEq(registry.declaredMbpsAtEpoch(b, _ep()), 100);

        // A newcomer takes the raised floor.
        address c = _onboard("c", 0, 100_000e18);
        assertEq(registry.floorMbps(c), newMin);
        assertEq(registry.declaredMbpsAtEpoch(c, _ep() + 1), newMin);
    }

    function test_floor_rejoinAfterDeregisterTakesNewFloor() public {
        address op = _onboard("op", 0, 100_000e18);
        vm.prank(admin);
        registry.setMinDeclaredMbps(500);
        assertEq(registry.floorMbps(op), 100);

        _warpEpochs(1);
        vm.prank(op);
        registry.deregisterNode();
        _register(op);
        assertEq(registry.floorMbps(op), 500);
        assertEq(registry.declaredMbpsAtEpoch(op, e0 + 2), 500);

        // e0+2 appends at the supply after the first 100 TOKEN burn.
        _warpEpochs(1);
        uint256 r2 = _liveRate();
        _poke(op);
        assertEq(_deposit(op), 100_000e18 - 100e18 - 500 * r2);
    }

    function test_floor_rejoinAfterLapseTakesNewFloor() public {
        address op = _onboard("op", 1000, 1500e18);
        _warpEpochs(2);
        _declare(op, 0); // settles: lapse at e0+2, 500 TOKEN left
        assertEq(registry.participatingSince(op), 0);
        assertEq(_deposit(op), 500e18);

        vm.prank(admin);
        registry.setMinDeclaredMbps(300);

        vm.expectEmit(true, false, false, true, address(registry));
        emit OperatorRegistry.Joined(op, e0 + 3, 300);
        vm.prank(op);
        registry.rejoin();
        assertEq(registry.floorMbps(op), 300);
        assertEq(registry.declaredMbpsAtEpoch(op, e0 + 3), 300);
    }

    function test_floor_cutAppliesAtNextDeclare() public {
        vm.prank(admin);
        registry.setMinDeclaredMbps(500);
        address op = _onboard("op", 0, 100_000e18);
        assertEq(registry.floorMbps(op), 500);

        vm.prank(admin);
        registry.setMinDeclaredMbps(200);

        _warpEpochs(1);
        registry.poke(op); // settle without a declaration
        assertEq(_deposit(op), 100_000e18 - 500e18, "the cut does not reach the run by itself");
        assertEq(registry.participatingSince(op), e0 + 1, "a poke keeps the run");
        assertEq(registry.floorMbps(op), 500);

        _declare(op, 0);
        assertEq(registry.floorMbps(op), 200);
        assertEq(registry.declaredMbpsAtEpoch(op, e0 + 1), 500, "the current epoch keeps its value");
        assertEq(registry.declaredMbpsAtEpoch(op, e0 + 2), 200);

        _warpEpochs(1);
        uint256 r2 = _liveRate();
        _poke(op);
        assertEq(_deposit(op), 100_000e18 - 500e18 - 200 * r2);
    }

    function test_floor_declareNeverRaisesTheFloor() public {
        address op = _onboard("op", 0, 100_000e18);
        vm.prank(admin);
        registry.setMinDeclaredMbps(800);
        _declare(op, 0);
        assertEq(registry.floorMbps(op), 100);
    }

    function test_setMinDeclaredMbps_boundsAndEvent() public {
        vm.startPrank(admin);
        vm.expectRevert(abi.encodeWithSelector(OperatorRegistry.ParamOutOfBounds.selector, 99, 100, 1000));
        registry.setMinDeclaredMbps(99);
        vm.expectRevert(abi.encodeWithSelector(OperatorRegistry.ParamOutOfBounds.selector, 1001, 100, 1000));
        registry.setMinDeclaredMbps(1001);
        vm.expectEmit(false, false, false, true, address(registry));
        emit OperatorRegistry.MinDeclaredMbpsUpdated(100, 1000);
        registry.setMinDeclaredMbps(1000);
        registry.setMinDeclaredMbps(100);
        vm.stopPrank();
        assertEq(registry.minDeclaredMbps(), 100);
    }

    // -----------------------------------------------------------------
    // Pause
    // -----------------------------------------------------------------

    function test_pause_neverBlocksFundWithdrawRejoinDeregister() public {
        address op = _onboard("op", 0, 250e18);
        address other = _onboard("other", 0, 1000e18);
        for (uint256 i = 0; i < 3; i++) {
            _warpEpochs(1);
            _poke(op);
        }
        assertEq(registry.participatingSince(op), 0, "lapsed at e0+3");
        vm.prank(admin);
        token.burn(600_000_000e18);

        vm.prank(admin);
        registry.pause();
        assertTrue(registry.paused());

        vm.prank(op);
        registry.rejoin();
        assertEq(registry.participatingSince(op), e0 + 4);

        _fund(op, 10e18);
        vm.prank(op);
        registry.withdraw(5e18, op);
        vm.prank(other);
        registry.deregisterNode();
        vm.prank(other);
        registry.withdraw(type(uint256).max, other);
        assertEq(_deposit(other), 0);
    }

    function test_pause_blocksRegistryWrites() public {
        address op = _onboard("op", 0, 1000e18);
        address fresh = _newOp("fresh");
        vm.prank(admin);
        registry.pause();

        vm.startPrank(fresh);
        vm.expectRevert(Pausable.EnforcedPause.selector);
        registry.registerNode(_nodeId(fresh), hex"", "", TERMS_HASH);
        vm.expectRevert(Pausable.EnforcedPause.selector);
        registry.declareMbps(200);
        vm.expectRevert(Pausable.EnforcedPause.selector);
        registry.bindNodeId(_nodeId(fresh));
        vm.stopPrank();

        vm.startPrank(op);
        vm.expectRevert(Pausable.EnforcedPause.selector);
        registry.updateMultiaddrs(hex"01");
        vm.expectRevert(Pausable.EnforcedPause.selector);
        registry.updateRegion("eu-west");
        vm.expectRevert(Pausable.EnforcedPause.selector);
        registry.migrate(fresh, hex"");
        vm.stopPrank();

        vm.prank(admin);
        registry.unpause();
        _declare(fresh, 200);
    }

    /// @notice #3124: the burn runs during a pause, so an operator can still
    ///         cut its capacity; only a raise waits for the unpause.
    function test_pause_allowsCapacityCutOnly() public {
        address op = _onboard("op", 0, 1000e18);
        _declare(op, 500);
        _warpEpochs(1);
        assertEq(registry.effectiveMbps(op), 500);

        vm.prank(admin);
        registry.pause();

        vm.prank(op);
        vm.expectRevert(Pausable.EnforcedPause.selector);
        registry.declareMbps(600);

        _declare(op, 200);
        _warpEpochs(1);
        assertEq(registry.effectiveMbps(op), 200, "the cut lands at the next epoch");
    }

    function test_pause_revertsWithoutRole() public {
        address op = _newOp("op");
        _expectMissingRole(op, registry.PAUSER_ROLE());
        vm.prank(op);
        registry.pause();
    }

    function test_unpause_revertsWithoutRole() public {
        vm.prank(admin);
        registry.pause();
        address op = _newOp("op");
        _expectMissingRole(op, registry.PAUSER_ROLE());
        vm.prank(op);
        registry.unpause();
    }

    function test_pause_revertsAfterSunset_andPauseLifts() public {
        vm.prank(admin);
        registry.pause();
        vm.warp(block.timestamp + 366 days);
        assertFalse(registry.paused(), "a pause ends at the sunset");
        vm.prank(admin);
        vm.expectRevert(SunsettingPausable.PauseExpired.selector);
        registry.pause();
    }

    function test_pauserRole_isAdministeredByFoundation() public view {
        assertEq(registry.getRoleAdmin(registry.PAUSER_ROLE()), registry.FOUNDATION_ROLE());
    }

    function test_foundationRole_isAdministeredByGovernance() public view {
        assertEq(registry.getRoleAdmin(registry.FOUNDATION_ROLE()), registry.GOVERNANCE_ROLE());
    }

    function test_pauserRole_governanceCannotGrant() public {
        bytes32 pauser = registry.PAUSER_ROLE();
        _expectMissingRole(admin, registry.FOUNDATION_ROLE());
        vm.prank(admin);
        registry.grantRole(pauser, address(0xBEEF));
    }

    function test_foundationRole_isRenounceable() public {
        bytes32 foundationRole = registry.FOUNDATION_ROLE();
        vm.prank(foundation);
        registry.renounceRole(foundationRole, foundation);
        assertFalse(registry.hasRole(foundationRole, foundation));
    }

    // -----------------------------------------------------------------
    // Governance setters and roles
    // -----------------------------------------------------------------

    function test_governanceSetters_onlyGovernance() public {
        address op = _newOp("op");
        bytes32 gov = registry.GOVERNANCE_ROLE();

        _expectMissingRole(op, gov);
        vm.prank(op);
        registry.setMinDeclaredMbps(200);
    }

    function test_setCurrentTermsHash_onlyFoundation() public {
        address op = _newOp("op");
        bytes32 foundationRole = registry.FOUNDATION_ROLE();

        _expectMissingRole(op, foundationRole);
        vm.prank(op);
        registry.setCurrentTermsHash(keccak256("v2"));

        // Governance holds no foundation power.
        _expectMissingRole(admin, foundationRole);
        vm.prank(admin);
        registry.setCurrentTermsHash(keccak256("v2"));
    }

    function test_renounceRole_governanceRoleReverts() public {
        bytes32 gov = registry.GOVERNANCE_ROLE();
        vm.prank(admin);
        vm.expectRevert(GovernedAccessControl.GovernanceRoleNotRenounceable.selector);
        registry.renounceRole(gov, admin);
        assertTrue(registry.hasRole(gov, admin));
    }

    // -----------------------------------------------------------------
    // Terms (ADR 019)
    // -----------------------------------------------------------------

    function test_registerNode_recordsTermsAcceptance() public {
        address op = _newOp("op");
        vm.expectEmit(true, true, false, true, address(registry));
        emit OperatorRegistry.TermsAccepted(_nodeId(op), TERMS_HASH, block.timestamp);
        _register(op);
    }

    function test_registerNode_revertsOnTermsHashMismatch() public {
        address op = _newOp("op");
        bytes32 stale = keccak256("decdn operator terms v0");
        vm.prank(op);
        vm.expectRevert(abi.encodeWithSelector(OperatorRegistry.TermsHashMismatch.selector, stale, TERMS_HASH));
        registry.registerNode(_nodeId(op), hex"", "", stale);
    }

    function test_setCurrentTermsHash_bindsNewRegistrantsOnly() public {
        bytes32 next = keccak256("decdn operator terms v2");
        vm.expectEmit(false, false, false, true, address(registry));
        emit OperatorRegistry.CurrentTermsHashUpdated(TERMS_HASH, next);
        vm.prank(foundation);
        registry.setCurrentTermsHash(next);
        assertEq(registry.currentTermsHash(), next);

        address op = _newOp("op");
        vm.prank(op);
        vm.expectRevert(abi.encodeWithSelector(OperatorRegistry.TermsHashMismatch.selector, TERMS_HASH, next));
        registry.registerNode(_nodeId(op), hex"", "", TERMS_HASH);
        vm.prank(op);
        registry.registerNode(_nodeId(op), hex"", "", next);
        assertTrue(registry.isRegistered(op));
    }

    function test_setCurrentTermsHash_revertsOnZero() public {
        vm.prank(foundation);
        vm.expectRevert(OperatorRegistry.ZeroTermsHash.selector);
        registry.setCurrentTermsHash(bytes32(0));
    }

    // -----------------------------------------------------------------
    // registerNode preconditions
    // -----------------------------------------------------------------

    function test_registerNode_storesNodeInfo() public {
        address op = _newOp("op");
        vm.expectEmit(true, true, false, true, address(registry));
        emit OperatorRegistry.NodeRegistered(_nodeId(op), op, hex"c0ffee", "us-east");
        _register(op);
        OperatorRegistry.NodeInfo memory info = registry.getNodeByAddress(op);
        assertEq(info.nodeId, _nodeId(op));
        assertEq(info.ethAddress, op);
        assertTrue(info.active);
        assertEq(info.multiaddrs, hex"c0ffee");
        assertEq(info.regionHint, "us-east");
        assertEq(registry.addressToNodeId(op), _nodeId(op));
    }

    function test_registerNode_preconditionReverts() public {
        address op = _newOp("op");
        vm.startPrank(op);
        vm.expectRevert(OperatorRegistry.ZeroNodeId.selector);
        registry.registerNode(bytes32(0), hex"", "", TERMS_HASH);

        bytes memory big = new bytes(MAX_MULTIADDR + 1);
        vm.expectRevert(abi.encodeWithSelector(OperatorRegistry.MultiaddrsTooLarge.selector, MAX_MULTIADDR + 1, 1024));
        registry.registerNode(_nodeId(op), big, "", TERMS_HASH);

        vm.expectRevert(abi.encodeWithSelector(OperatorRegistry.RegionHintTooLong.selector, 17, 16));
        registry.registerNode(_nodeId(op), hex"", "0123456789abcdefg", TERMS_HASH);
        vm.stopPrank();

        _register(op);
        vm.prank(op);
        vm.expectRevert(OperatorRegistry.NodeAlreadyRegistered.selector);
        registry.registerNode(_nodeId(op), hex"", "", TERMS_HASH);
    }

    // -----------------------------------------------------------------
    // NodeId claims: several addresses may claim one NodeId
    // -----------------------------------------------------------------

    function test_registerNode_twoAddressesClaimOneNodeId() public {
        bytes32 shared = keccak256("shared");
        address a = _newOp("a");
        address b = _newOp("b");
        _fund(a, 1000e18);
        _fund(b, 1000e18);
        vm.prank(a);
        registry.registerNode(shared, hex"", "", TERMS_HASH);
        vm.expectEmit(true, true, false, true, address(registry));
        emit OperatorRegistry.NodeRegistered(shared, b, hex"", "");
        vm.prank(b);
        registry.registerNode(shared, hex"", "", TERMS_HASH);
        _warpEpochs(1);

        assertTrue(registry.isActive(a));
        assertTrue(registry.isActive(b));
        (bytes32 nodeIdA, bool activeA) = registry.nodeIdOf(a);
        (bytes32 nodeIdB, bool activeB) = registry.nodeIdOf(b);
        assertEq(nodeIdA, shared);
        assertEq(nodeIdB, shared);
        assertTrue(activeA);
        assertTrue(activeB);
        assertEq(registry.getParticipatingNodeCount(), 2);
    }

    function test_bindNodeId_toNodeIdAnotherAddressClaims() public {
        address a = _onboard("a", 0, 0);
        address b = _onboard("b", 0, 0);
        vm.expectEmit(true, true, false, true, address(registry));
        emit OperatorRegistry.NodeIdBound(b, _nodeId(a), e0);
        vm.prank(b);
        registry.bindNodeId(_nodeId(a));

        assertEq(registry.addressToNodeId(a), _nodeId(a), "the first claim stands");
        assertEq(registry.addressToNodeId(b), _nodeId(a));
        assertEq(registry.getNodeByAddress(b).nodeId, _nodeId(a));
        assertTrue(registry.isRegistered(a));
        assertTrue(registry.isRegistered(b));
    }

    function test_registerNode_otherNodeIdThanCurrentClaimReverts() public {
        address a = _onboard("a", 0, 0);
        vm.prank(a);
        registry.deregisterNode();
        bytes32 other = keccak256("other");
        vm.prank(a);
        vm.expectRevert(abi.encodeWithSelector(OperatorRegistry.AddressAlreadyBound.selector, _nodeId(a)));
        registry.registerNode(other, hex"", "", TERMS_HASH);
    }

    // -----------------------------------------------------------------
    // NodeId binding: bind epoch, rebind
    // -----------------------------------------------------------------

    function test_nodeIdBoundEpoch_recordedAndEmitted() public {
        address op = _newOp("op");
        vm.expectEmit(true, true, false, true, address(registry));
        emit OperatorRegistry.NodeIdBound(op, _nodeId(op), e0);
        _register(op);
        assertEq(registry.nodeIdBoundEpoch(op), e0);

        // Rotating the NodeId restamps the epoch.
        _warpEpochs(2);
        bytes32 rotated = keccak256("rotated");
        vm.expectEmit(true, true, false, true, address(registry));
        emit OperatorRegistry.NodeIdBound(op, rotated, e0 + 2);
        vm.prank(op);
        registry.bindNodeId(rotated);
        assertEq(registry.nodeIdBoundEpoch(op), e0 + 2);
        assertEq(registry.addressToNodeId(op), rotated);
        assertEq(registry.getNodeByAddress(op).nodeId, rotated);

        // Rebinding the same NodeId keeps the epoch.
        _warpEpochs(1);
        vm.expectEmit(true, true, false, true, address(registry));
        emit OperatorRegistry.NodeIdBound(op, rotated, e0 + 2);
        vm.prank(op);
        registry.bindNodeId(rotated);
        assertEq(registry.nodeIdBoundEpoch(op), e0 + 2);

        // Re-registering under the held NodeId keeps the epoch too.
        vm.prank(op);
        registry.deregisterNode();
        _warpEpochs(1);
        vm.prank(op);
        registry.registerNode(rotated, hex"", "", TERMS_HASH);
        assertEq(registry.nodeIdBoundEpoch(op), e0 + 2);
    }

    function test_bindNodeId_revertsOnZeroNodeId() public {
        address b = _newOp("b");
        vm.prank(b);
        vm.expectRevert(OperatorRegistry.ZeroNodeId.selector);
        registry.bindNodeId(bytes32(0));
    }

    function test_bindNodeId_rebindRequiresNoTermsAcceptance() public {
        address op = _onboard("op", 0, 0);
        vm.prank(foundation);
        registry.setCurrentTermsHash(keccak256("decdn operator terms v2"));
        bytes32 rotated = keccak256("rotated");
        vm.prank(op);
        registry.bindNodeId(rotated);
        assertEq(registry.addressToNodeId(op), rotated);
    }

    // -----------------------------------------------------------------
    // Multiaddrs and region (ADR 001 § Node Region Metadata)
    // -----------------------------------------------------------------

    function test_updateMultiaddrs_sizeAndBackToBack() public {
        address op = _onboard("op", 0, 0);
        bytes memory big = new bytes(MAX_MULTIADDR + 1);
        vm.prank(op);
        vm.expectRevert(abi.encodeWithSelector(OperatorRegistry.MultiaddrsTooLarge.selector, MAX_MULTIADDR + 1, 1024));
        registry.updateMultiaddrs(big);

        vm.expectEmit(true, false, false, true, address(registry));
        emit OperatorRegistry.NodeMultiaddrUpdated(_nodeId(op), hex"beef");
        vm.prank(op);
        registry.updateMultiaddrs(hex"beef");
        assertEq(registry.getNodeByAddress(op).multiaddrs, hex"beef");

        vm.prank(op);
        registry.updateMultiaddrs(hex"01");
        assertEq(registry.getNodeByAddress(op).multiaddrs, hex"01");
    }

    function test_updateMultiaddrs_revertsWhenNotRegistered() public {
        address op = _newOp("op");
        vm.prank(op);
        vm.expectRevert(OperatorRegistry.NodeNotActive.selector);
        registry.updateMultiaddrs(hex"01");
    }

    function test_updateRegion_backToBack_noCooldown() public {
        address op = _onboard("op", 0, 0);
        vm.expectEmit(true, false, false, true, address(registry));
        emit OperatorRegistry.RegionUpdated(_nodeId(op), "us-east", "eu-west");
        vm.prank(op);
        registry.updateRegion("eu-west");
        vm.expectEmit(true, false, false, true, address(registry));
        emit OperatorRegistry.RegionUpdated(_nodeId(op), "eu-west", "ap-south");
        vm.prank(op);
        registry.updateRegion("ap-south");
        assertEq(registry.getNodeByAddress(op).regionHint, "ap-south");
    }

    function test_updateRegion_reverts() public {
        address op = _newOp("op");
        vm.prank(op);
        vm.expectRevert(OperatorRegistry.NodeNotActive.selector);
        registry.updateRegion("eu-west");

        _register(op);
        vm.prank(op);
        vm.expectRevert(abi.encodeWithSelector(OperatorRegistry.RegionHintTooLong.selector, 17, 16));
        registry.updateRegion("0123456789abcdefg");
    }

    function test_reRegister_intoNewRegion_storesHint() public {
        address op = _onboard("op", 0, 0);
        vm.prank(op);
        registry.deregisterNode();
        vm.prank(op);
        registry.registerNode(_nodeId(op), hex"", "eu-west", TERMS_HASH);
        assertEq(registry.getNodeByAddress(op).regionHint, "eu-west");
    }
}

/// @title OperatorRegistry gas snapshots
/// @notice Deterministic calls on one participating operator, named for the
///         gas snapshot.
contract OperatorRegistryGasTest is OperatorRegistryFixture {
    address internal op;

    function setUp() public override {
        super.setUp();
        op = _onboard("gas-op", 0, 100_000e18);
    }

    function test_gas_fund() public {
        vm.prank(op);
        registry.fund(op, 1e18);
    }

    function test_gas_withdraw() public {
        vm.prank(op);
        registry.withdraw(1e18, op);
    }

    function test_gas_declareMbps() public {
        vm.prank(op);
        registry.declareMbps(500);
    }

    function test_gas_catchUp_1Epoch() public {
        _catchUp(1);
    }

    function test_gas_catchUp_4Epochs() public {
        _catchUp(4);
    }

    function test_gas_catchUp_26Epochs() public {
        _catchUp(26);
    }

    /// @dev The first touch after `n` idle epochs appends them all and
    ///      settles the operator.
    function _catchUp(uint256 n) internal {
        _warpEpochs(n);
        vm.prank(op);
        registry.fund(op, 1e18);
        assertEq(_deposit(op), 100_000e18 + 1e18 - n * 100e18);
    }
}

/// @notice Drives the registry through random sequences of deposits (from
///         the operator and from a third party), withdrawals, declarations, (de)registrations, rejoins, `k` steps,
///         floor changes, holder burns and time.
contract OperatorRegistryHandler is Test {
    OperatorRegistry internal registry;
    Token internal token;
    address internal admin;
    address[] internal _actors;
    address internal constant WITHDRAW_SINK = address(0x5111C);

    uint256 public ghostFunded;
    uint256 public ghostWithdrawn;
    uint256 public ghostHolderBurn;
    /// Set when a fund from a caller other than the operator starts a run.
    bool public ghostThirdPartyJoined;
    /// Set when a fund from a caller other than the operator adds less than
    /// one epoch's burn.
    bool public ghostShortTopUpLanded;
    /// Set when such a fund reverts though it pays one epoch, or reverts with
    /// another error than `TopUpBelowOneEpoch`.
    bool public ghostTopUpRefusedWrong;

    constructor(OperatorRegistry registry_, Token token_, address admin_) {
        registry = registry_;
        token = token_;
        admin = admin_;
        for (uint256 i = 0; i < 4; i++) {
            _actors.push(address(uint160(0x1000 + i)));
        }
        token.approve(address(registry), type(uint256).max);
    }

    function actors() external view returns (address[] memory) {
        return _actors;
    }

    function _actor(uint256 seed) internal view returns (address) {
        return _actors[seed % _actors.length];
    }

    /// A fund from the handler: never the operator, so it never starts a
    /// run, and it lands exactly when it adds at least one epoch's burn. It
    /// may settle a lapse, which ends a run.
    function fund(uint256 seed, uint256 amount) external {
        address op = _actor(seed);
        amount = bound(amount, 1, 3000e18);
        uint64 before = registry.participatingSince(op);
        // The fund settles first, so an operator whose run lapsed is priced as
        // one with no run.
        uint256 floor = before == 0 ? registry.minDeclaredMbps() : registry.floorMbps(op);
        uint256 mbps = registry.declaredMbps(op);
        uint256 oneEpoch = (mbps > floor ? mbps : floor) * (registry.k() * token.totalSupply() / 1e18);
        try registry.fund(op, amount) {
            ghostFunded += amount;
            if (amount < oneEpoch) ghostShortTopUpLanded = true;
            uint64 after_ = registry.participatingSince(op);
            if (after_ != 0 && after_ != before) ghostThirdPartyJoined = true;
        } catch (bytes memory err) {
            if (amount >= oneEpoch || bytes4(err) != OperatorRegistry.TopUpBelowOneEpoch.selector) {
                ghostTopUpRefusedWrong = true;
            }
        }
    }

    /// A fund the operator sends to its own deposit, which may start a run.
    function fundSelf(uint256 seed, uint256 amount) external {
        address op = _actor(seed);
        amount = bound(amount, 1, 3000e18);
        token.transfer(op, amount);
        vm.startPrank(op);
        token.approve(address(registry), amount);
        try registry.fund(op, amount) {
            ghostFunded += amount;
        } catch { }
        vm.stopPrank();
    }

    function withdraw(uint256 seed, uint256 amount) external {
        address op = _actor(seed);
        if (amount % 4 == 0) {
            amount = type(uint256).max;
        } else {
            (uint256 dep,) = registry.depositOf(op);
            amount = bound(amount, 1, dep + 100e18);
        }
        uint256 before = token.balanceOf(WITHDRAW_SINK);
        vm.prank(op);
        try registry.withdraw(amount, WITHDRAW_SINK) {
            ghostWithdrawn += token.balanceOf(WITHDRAW_SINK) - before;
        } catch { }
    }

    function declare(uint256 seed, uint256 mbps) external {
        mbps = bound(mbps, 0, 3000);
        vm.prank(_actor(seed));
        try registry.declareMbps(mbps) { } catch { }
    }

    function register(uint256 seed) external {
        address op = _actor(seed);
        bytes32 terms = registry.currentTermsHash();
        vm.prank(op);
        try registry.registerNode(keccak256(abi.encode(op)), hex"", "", terms) { } catch { }
    }

    function deregister(uint256 seed) external {
        vm.prank(_actor(seed));
        try registry.deregisterNode() { } catch { }
    }

    function rejoin(uint256 seed) external {
        vm.prank(_actor(seed));
        try registry.rejoin() { } catch { }
    }

    function warp(uint256 secs) external {
        vm.warp(block.timestamp + bound(secs, 1 hours, 3 * 7 days));
    }

    function scaleK(uint256 bps) external {
        bps = bound(bps, 5000, 12_000);
        uint64 cur = uint64(block.timestamp / 7 days);
        vm.prank(admin);
        try registry.scaleK(bps, cur) { } catch { }
    }

    function setMinDeclaredMbps(uint256 v) external {
        v = bound(v, 100, 1000);
        vm.prank(admin);
        registry.setMinDeclaredMbps(v);
    }

    function holderBurn(uint256 amount) external {
        amount = bound(amount, 0, token.balanceOf(admin) / 100);
        vm.prank(admin);
        token.burn(amount);
        ghostHolderBurn += amount;
    }
}

/// @title OperatorRegistry invariants
/// @notice The registry's TOKEN balance always equals the sum of settled
///         deposits, which split into projected deposits and unsettled
///         charges; supply falls only by settled charges and holder burns.
contract OperatorRegistryInvariantTest is Test {
    uint256 internal constant SUPPLY0 = 1_000_000_000e18;

    Token internal token;
    OperatorRegistry internal registry;
    OperatorRegistryHandler internal handler;
    address internal admin = address(0xA11CE);

    function setUp() public {
        vm.warp(1_800_000_000);
        token = new Token(admin);
        registry = new OperatorRegistry(token, admin, 1e9, keccak256("decdn operator terms v1"));
        handler = new OperatorRegistryHandler(registry, token, admin);
        vm.prank(admin);
        token.transfer(address(handler), 100_000_000e18);
        targetContract(address(handler));
    }

    function invariant_balanceEqualsProjectedPlusUnsettled() public view {
        address[] memory a = handler.actors();
        uint256 settled;
        uint256 projected;
        for (uint256 i = 0; i < a.length; i++) {
            (uint256 dep,) = registry.depositOf(a[i]);
            uint256 proj = registry.projectedDeposit(a[i]);
            assertLe(proj, dep, "a charge never exceeds the deposit");
            settled += dep;
            projected += proj;
        }
        uint256 unsettled = settled - projected;
        assertEq(token.balanceOf(address(registry)), projected + unsettled);
        assertEq(token.balanceOf(address(registry)), settled);
    }

    function invariant_supplyFallsOnlyByChargesAndHolderBurns() public view {
        uint256 burnedByRegistry = handler.ghostFunded() - handler.ghostWithdrawn() - token.balanceOf(address(registry));
        assertEq(SUPPLY0 - token.totalSupply(), burnedByRegistry + handler.ghostHolderBurn());
    }

    function invariant_runImpliesRegistered() public view {
        address[] memory a = handler.actors();
        for (uint256 i = 0; i < a.length; i++) {
            if (registry.participatingSince(a[i]) != 0) {
                assertTrue(registry.isRegistered(a[i]), "a run needs a registered node");
                assertGe(registry.floorMbps(a[i]), 100);
            }
        }
    }

    function invariant_thirdPartyFundNeverStartsRun() public view {
        assertFalse(handler.ghostThirdPartyJoined(), "a fund from another caller started a run");
    }

    function invariant_thirdPartyTopUpPaysAnEpoch() public view {
        assertFalse(handler.ghostShortTopUpLanded(), "a short top-up from another caller landed");
        assertFalse(handler.ghostTopUpRefusedWrong(), "a top-up of one epoch or more was refused");
    }

    function invariant_kPositive() public view {
        assertGt(registry.k(), 0);
    }
}
