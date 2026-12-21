// SPDX-License-Identifier: MIT
pragma solidity 0.8.28;

import { Pausable } from "@openzeppelin/contracts/utils/Pausable.sol";

import { OperatorRegistry } from "../src/OperatorRegistry.sol";

import { OriginAssignment } from "../src/OriginAssignment.sol";
import { ManualVettingPolicy } from "../src/ManualVettingPolicy.sol";
import { IVettingPolicy } from "../src/interfaces/IVettingPolicy.sol";

import { OperatorRegistryFixture } from "./OperatorRegistry.t.sol";
import { MockPublisherRegistry } from "./OriginAssignment.t.sol";

/// @notice ERC-1271 wallet that accepts exactly one approved hash.
contract MockErc1271Wallet {
    bytes32 public approvedHash;

    function approveHash(bytes32 h) external {
        approvedHash = h;
    }

    function isValidSignature(bytes32 h, bytes calldata) external view returns (bytes4) {
        return h != bytes32(0) && h == approvedHash ? bytes4(0x1626ba7e) : bytes4(0xffffffff);
    }
}

/// @title OperatorRegistry migrate tests
/// @notice `migrate` moves the registration, NodeId, deposit and declaration
///         to a fresh address that accepts it, settling first and restarting
///         tenure; the old address is barred for good.
contract OperatorRegistryMigrateTest is OperatorRegistryFixture {
    uint256 internal constant NEW_PK = 0xBEEF;
    address internal from;
    address internal to;

    function setUp() public override {
        super.setUp();
        from = _onboard("from", 250, 1000e18);
        to = vm.addr(NEW_PK);
    }

    function _accept(uint256 pk, address from_, address to_) internal view returns (bytes memory) {
        (uint8 v, bytes32 r, bytes32 s) = vm.sign(pk, registry.migrationDigest(from_, to_));
        return abi.encodePacked(r, s, v);
    }

    function _migrate() internal {
        bytes memory sig = _accept(NEW_PK, from, to);
        vm.prank(from);
        registry.migrate(to, sig);
    }

    function test_migrate_movesEverything() public {
        _warpEpochs(3);
        uint64 cur = _ep();
        bytes32 nodeId = _nodeId(from);
        uint256 supplyBefore = token.totalSupply();
        bytes memory sig = _accept(NEW_PK, from, to);

        vm.expectEmit(true, false, false, true, address(registry));
        emit OperatorRegistry.Charged(from, 750e18, cur);
        vm.expectEmit(true, false, false, true, address(registry));
        emit OperatorRegistry.EffectiveMbpsUpdated(to, cur, 0);
        vm.expectEmit(true, false, false, true, address(registry));
        emit OperatorRegistry.EffectiveMbpsUpdated(to, cur + 1, 250);
        vm.expectEmit(true, true, false, false, address(registry));
        emit OperatorRegistry.Migrated(from, to);
        vm.expectEmit(true, true, false, true, address(registry));
        emit OperatorRegistry.NodeIdBound(to, nodeId, e0);
        vm.expectEmit(true, true, false, true, address(registry));
        emit OperatorRegistry.TermsAccepted(nodeId, TERMS_HASH, block.timestamp);
        vm.prank(from);
        registry.migrate(to, sig);

        assertEq(supplyBefore - token.totalSupply(), 750e18, "settles first");

        // Registration and NodeId.
        assertFalse(registry.isRegistered(from));
        assertTrue(registry.isRegistered(to));
        assertEq(registry.migratedTo(from), to);
        assertEq(registry.addressToNodeId(to), nodeId);
        assertEq(registry.addressToNodeId(from), bytes32(0));
        assertEq(registry.nodeIdBoundEpoch(to), e0, "the bind epoch carries over");
        assertEq(registry.nodeIdBoundEpoch(from), 0);
        OperatorRegistry.NodeInfo memory info = registry.getNodeByAddress(to);
        assertEq(info.nodeId, nodeId);
        assertEq(info.ethAddress, to);
        assertTrue(info.active);
        assertEq(info.multiaddrs, hex"c0ffee");
        assertEq(info.regionHint, "us-east");
        assertEq(registry.getNodeByAddress(from).nodeId, bytes32(0));
        assertEq(registry.getParticipatingNodeCount(), 1);
        (OperatorRegistry.NodeInfo[] memory page,, uint64[] memory since, uint64[] memory bound) =
            registry.getParticipatingNodes(0, 10);
        assertEq(page[0].ethAddress, to);
        assertEq(since[0], cur);
        assertEq(bound[0], e0);

        // Deposit and declaration.
        (uint256 dep, uint64 paidThrough) = registry.depositOf(to);
        assertEq(dep, 250e18);
        assertEq(paidThrough, cur);
        (dep, paidThrough) = registry.depositOf(from);
        assertEq(dep, 0);
        assertEq(paidThrough, 0);
        assertEq(registry.declaredMbps(to), 250);
        assertEq(registry.floorMbps(to), 100, "the floor carries over");
        assertEq(registry.declaredMbpsAtEpoch(to, cur), 0, "the paid capacity of this epoch stays with the old address");
        assertEq(registry.declaredMbpsAtEpoch(from, cur), 250);
        assertEq(registry.declaredMbpsAtEpoch(to, cur + 1), 250);
        assertEq(registry.declaredMbpsAtEpoch(to, cur - 1), 0);

        // Tenure restarts at the current epoch, which is paid.
        assertEq(registry.participatingSince(to), cur);
        assertTrue(registry.isActive(to));
        assertFalse(registry.isParticipating(to, cur - 1));
        assertEq(registry.participatingSince(from), 0);
        assertFalse(registry.isActive(from));

        // The run continues under the new address.
        _warpEpochs(1);
        uint256 r = _liveRate();
        _poke(to);
        assertEq(_deposit(to), 250e18 - 250 * r, "the new address pays the next epoch");
        assertTrue(registry.isActive(to));
    }

    function test_migrate_inJoinEpochKeepsNextEpochStart() public {
        _migrate();
        assertEq(registry.participatingSince(to), e0 + 1);
        assertFalse(registry.isParticipating(to, e0));
        assertTrue(registry.isParticipating(to, e0 + 1));
        assertEq(registry.declaredMbpsAtEpoch(to, e0 + 1), 250);
    }

    function test_migrate_settlesAPendingLapse() public {
        _warpEpochs(6); // 1000 TOKEN covers 4 epochs at 250
        uint64 cur = _ep();
        bytes memory sig = _accept(NEW_PK, from, to);
        vm.expectEmit(true, false, false, true, address(registry));
        emit OperatorRegistry.Lapsed(from, e0 + 5);
        vm.prank(from);
        registry.migrate(to, sig);

        assertTrue(registry.isRegistered(to));
        assertEq(registry.participatingSince(to), 0, "no run to carry");
        assertEq(registry.getParticipatingNodeCount(), 0, "neither address is listed");
        assertEq(registry.declaredMbpsAtEpoch(to, cur), 0);
        assertEq(_deposit(to), 0);

        vm.prank(admin);
        registry.fund(to, 500e18);
        assertEq(registry.participatingSince(to), 0, "a third-party fund starts no run");

        vm.prank(to);
        registry.rejoin();
        assertEq(registry.participatingSince(to), cur + 1, "the new address rejoins");
        assertEq(registry.floorMbps(to), 100);
    }

    function test_migrate_newAddressCanLeaveAndWithdraw() public {
        _migrate();
        vm.prank(to);
        registry.deregisterNode();
        uint256 before = token.balanceOf(to);
        vm.prank(to);
        registry.withdraw(type(uint256).max, to);
        assertEq(token.balanceOf(to) - before, 1000e18);
    }

    function test_migrate_oldAddressIsBarred() public {
        _migrate();

        vm.prank(from);
        vm.expectRevert(abi.encodeWithSelector(OperatorRegistry.AddressMigrated.selector, from));
        registry.registerNode(keccak256("fresh"), hex"", "", TERMS_HASH);

        vm.prank(admin);
        vm.expectRevert(abi.encodeWithSelector(OperatorRegistry.AddressMigrated.selector, from));
        registry.fund(from, 1e18);

        vm.prank(from);
        vm.expectRevert(abi.encodeWithSelector(OperatorRegistry.AddressMigrated.selector, from));
        registry.bindNodeId(keccak256("fresh"));

        vm.prank(from);
        vm.expectRevert(OperatorRegistry.NodeNotActive.selector);
        registry.migrate(makeAddr("again"), hex"");

        vm.prank(from);
        vm.expectRevert(OperatorRegistry.NodeNotActive.selector);
        registry.rejoin();

        vm.prank(from);
        vm.expectRevert(abi.encodeWithSelector(OperatorRegistry.InsufficientDeposit.selector, 1, 0));
        registry.withdraw(1, from);

        vm.prank(from);
        vm.expectRevert(abi.encodeWithSelector(OperatorRegistry.AddressMigrated.selector, from));
        registry.declareMbps(400);
    }

    function test_migrate_targetConstraints() public {
        vm.startPrank(from);
        vm.expectRevert(OperatorRegistry.ZeroAddress.selector);
        registry.migrate(address(0), hex"");
        vm.expectRevert(abi.encodeWithSelector(OperatorRegistry.MigrationTargetUsed.selector, from));
        registry.migrate(from, hex"");
        vm.stopPrank();

        // A registered address, and one registered before.
        address other = _onboard("other", 0, 0);
        vm.prank(from);
        vm.expectRevert(abi.encodeWithSelector(OperatorRegistry.MigrationTargetUsed.selector, other));
        registry.migrate(other, hex"");
        vm.prank(other);
        registry.deregisterNode();
        vm.prank(from);
        vm.expectRevert(abi.encodeWithSelector(OperatorRegistry.MigrationTargetUsed.selector, other));
        registry.migrate(other, hex"");

        // An address holding a NodeId without a registration.
        address binder = makeAddr("binder");
        vm.prank(binder);
        registry.bindNodeId(keccak256("binder-node"));
        vm.prank(from);
        vm.expectRevert(abi.encodeWithSelector(OperatorRegistry.MigrationTargetUsed.selector, binder));
        registry.migrate(binder, hex"");
    }

    /// A declaration made earlier in the migration epoch applies from the
    /// next epoch under the new address, which holds no capacity before it.
    function test_migrate_declarationAppliesNextEpoch() public {
        _warpEpochs(2);
        uint64 cur = _ep();
        vm.prank(from);
        registry.declareMbps(400);
        _migrate();
        assertEq(registry.declaredMbpsAtEpoch(to, cur), 0, "no capacity in the migration epoch");
        assertEq(registry.declaredMbpsAtEpoch(to, cur + 1), 400, "the declaration applies next epoch");
    }

    /// The same holds in the first epoch of a run.
    function test_migrate_firstRunEpochDeclarationAppliesNextEpoch() public {
        _warpEpochs(1);
        uint64 cur = _ep();
        assertEq(registry.participatingSince(from), cur, "the run starts this epoch");
        vm.prank(from);
        registry.declareMbps(400);
        _migrate();
        assertEq(registry.declaredMbpsAtEpoch(to, cur), 0, "no capacity in the migration epoch");
        assertEq(registry.declaredMbpsAtEpoch(to, cur + 1), 400, "the declaration applies next epoch");
    }

    /// One epoch's burn buys one epoch's cap: a chain of moves in one epoch
    /// leaves the paid capacity at the first address only.
    function test_migrate_chainHoldsOneEpochCap() public {
        _warpEpochs(2);
        uint64 cur = _ep();
        _migrate();
        uint256 thirdPk = 0xF00D;
        address third = vm.addr(thirdPk);
        bytes memory sig = _accept(thirdPk, to, third);
        vm.prank(to);
        registry.migrate(third, sig);

        uint256 capacity = registry.declaredMbpsAtEpoch(from, cur) + registry.declaredMbpsAtEpoch(to, cur)
            + registry.declaredMbpsAtEpoch(third, cur);
        assertEq(capacity, 250, "the three addresses hold one cap between them");
        assertFalse(registry.isParticipating(from, cur));
        assertFalse(registry.isParticipating(to, cur));
        assertEq(registry.declaredMbpsAtEpoch(third, cur + 1), 250, "the run carries its capacity forward");
    }

    /// A deposit someone funded to the target joins the moved deposit, so
    /// funding the target cannot block a migration.
    function test_migrate_targetDepositJoinsMovedDeposit() public {
        vm.prank(admin);
        registry.fund(to, 100e18); // one epoch at the floor
        _migrate();
        (uint256 dep,) = registry.depositOf(to);
        assertEq(dep, 1000e18 + 100e18);
    }

    function test_migrate_migratedAddressIsNoTarget() public {
        _migrate();
        address next = _onboard("next", 0, 0);
        vm.prank(next);
        vm.expectRevert(abi.encodeWithSelector(OperatorRegistry.MigrationTargetUsed.selector, from));
        registry.migrate(from, hex"");
    }

    /// No move reaches back into its own chain, so a walk of `migratedTo`
    /// always ends.
    function test_migrate_chainNeverLoops() public {
        _migrate();
        vm.prank(to);
        vm.expectRevert(abi.encodeWithSelector(OperatorRegistry.MigrationTargetUsed.selector, from));
        registry.migrate(from, hex"");

        uint256 thirdPk = 0xF00D;
        address third = vm.addr(thirdPk);
        bytes memory sig = _accept(thirdPk, to, third);
        vm.prank(to);
        registry.migrate(third, sig);

        vm.startPrank(third);
        vm.expectRevert(abi.encodeWithSelector(OperatorRegistry.MigrationTargetUsed.selector, from));
        registry.migrate(from, hex"");
        vm.expectRevert(abi.encodeWithSelector(OperatorRegistry.MigrationTargetUsed.selector, to));
        registry.migrate(to, hex"");
        vm.stopPrank();
    }

    function test_migrate_revertsWhenCallerNotRegistered() public {
        address stranger = _newOp("stranger");
        vm.prank(stranger);
        vm.expectRevert(OperatorRegistry.NodeNotActive.selector);
        registry.migrate(to, hex"");
    }

    function test_migrate_badAcceptance() public {
        // Signed by the wrong key.
        bytes memory wrongKey = _accept(0xBAD, from, to);
        vm.prank(from);
        vm.expectRevert(OperatorRegistry.InvalidAcceptance.selector);
        registry.migrate(to, wrongKey);

        // Signed for another source address.
        bytes memory wrongFrom = _accept(NEW_PK, makeAddr("someone"), to);
        vm.prank(from);
        vm.expectRevert(OperatorRegistry.InvalidAcceptance.selector);
        registry.migrate(to, wrongFrom);

        // Empty.
        vm.prank(from);
        vm.expectRevert(OperatorRegistry.InvalidAcceptance.selector);
        registry.migrate(to, hex"");

        // Signed under terms the foundation has since replaced.
        bytes memory stale = _accept(NEW_PK, from, to);
        vm.prank(foundation);
        registry.setCurrentTermsHash(keccak256("decdn operator terms v2"));
        vm.prank(from);
        vm.expectRevert(OperatorRegistry.InvalidAcceptance.selector);
        registry.migrate(to, stale);

        // A fresh acceptance under the new terms works.
        bytes memory fresh = _accept(NEW_PK, from, to);
        vm.prank(from);
        registry.migrate(to, fresh);
        assertTrue(registry.isRegistered(to));
    }

    function test_migrate_digestBindsChainRegistryAndParties() public {
        bytes32 d = registry.migrationDigest(from, to);
        assertTrue(d != registry.migrationDigest(to, from));
        vm.chainId(block.chainid + 1);
        assertTrue(d != registry.migrationDigest(from, to));
    }

    function test_migrate_erc1271Acceptance() public {
        MockErc1271Wallet wallet = new MockErc1271Wallet();
        vm.prank(from);
        vm.expectRevert(OperatorRegistry.InvalidAcceptance.selector);
        registry.migrate(address(wallet), hex"");

        wallet.approveHash(registry.migrationDigest(from, address(wallet)));
        vm.prank(from);
        registry.migrate(address(wallet), hex"");
        assertTrue(registry.isRegistered(address(wallet)));
        assertEq(_deposit(address(wallet)), 1000e18);
        assertEq(registry.addressToNodeId(address(wallet)), _nodeId(from));
    }

    function test_migrate_pausedReverts() public {
        bytes memory sig = _accept(NEW_PK, from, to);
        vm.prank(admin);
        registry.pause();
        vm.prank(from);
        vm.expectRevert(Pausable.EnforcedPause.selector);
        registry.migrate(to, sig);
    }

    function test_migrate_newAddressCanRotateNodeId() public {
        _warpEpochs(2);
        _migrate();
        _warpEpochs(1);
        bytes32 rotated = keccak256("rotated");
        vm.prank(to);
        registry.bindNodeId(rotated);
        assertEq(registry.nodeIdBoundEpoch(to), _ep());
        assertEq(registry.addressToNodeId(to), rotated);
        assertEq(registry.getNodeByAddress(to).nodeId, rotated);
    }

    /// `OriginAssignment` over this registry, with `from` seated in one
    /// namespace by a vetted publisher.
    function _seatFrom(uint256 ns) internal returns (OriginAssignment oa) {
        address publisher = makeAddr("publisher");
        MockPublisherRegistry publishers = new MockPublisherRegistry();
        publishers.setOwner(ns, publisher);
        ManualVettingPolicy policy = new ManualVettingPolicy(admin, admin);
        vm.prank(admin);
        policy.setVetted(publisher, true);
        oa = new OriginAssignment(registry, publishers, IVettingPolicy(address(policy)), admin);
        vm.prank(publisher);
        oa.addOrigin(ns, from);
    }

    /// After `migrate`, a prune moves the origin seat to the new
    /// address, and the namespace keeps its origin.
    function test_migrate_pruneMovesOriginSeat() public {
        OriginAssignment oa = _seatFrom(1);
        _migrate();

        vm.expectEmit(true, true, true, true, address(oa));
        emit OriginAssignment.OriginMigrated(1, from, to, address(this));
        oa.pruneInactiveOrigin(1, from);

        address[] memory seats = oa.getOrigins(1);
        assertEq(seats.length, 1);
        assertEq(seats[0], to);
        assertEq(oa.assignedNamespaceCount(), 1);
    }

    /// The seat follows two moves to the registered end of the chain.
    function test_migrate_pruneFollowsChainedMoves() public {
        OriginAssignment oa = _seatFrom(1);
        _migrate();
        uint256 thirdPk = 0xF00D;
        address third = vm.addr(thirdPk);
        bytes memory sig = _accept(thirdPk, to, third);
        vm.prank(to);
        registry.migrate(third, sig);

        oa.pruneInactiveOrigin(1, from);

        assertTrue(oa.isAuthorizedOrigin(1, third));
        assertFalse(oa.isAuthorizedOrigin(1, to));
    }

    /// Seating the new address drops the old seat, so the set never holds
    /// both and the event names the old address.
    function test_addOrigin_dropsTheSeatOfTheAddressThatMigratedToIt() public {
        OriginAssignment oa = _seatFrom(1);
        _migrate();
        address publisher = makeAddr("publisher");

        vm.expectEmit(true, true, true, true, address(oa));
        emit OriginAssignment.InactiveOriginPruned(1, from, publisher);
        vm.prank(publisher);
        oa.addOrigin(1, to);

        address[] memory seats = oa.getOrigins(1);
        assertEq(seats.length, 1);
        assertEq(seats[0], to);
    }

    /// A removal of the new address lasts: a prune of the old address does
    /// not seat it again.
    function test_pruneDoesNotRestoreARemovedOrigin() public {
        OriginAssignment oa = _seatFrom(1);
        _migrate();
        address publisher = makeAddr("publisher");
        vm.startPrank(publisher);
        oa.addOrigin(1, to);
        oa.removeOrigin(1, to);
        vm.stopPrank();

        // `addOrigin` dropped the old seat, so the prune has no seat to move.
        vm.prank(makeAddr("anyone"));
        vm.expectRevert(abi.encodeWithSelector(OriginAssignment.NotAuthorizedOrigin.selector, uint256(1), from));
        oa.pruneInactiveOrigin(1, from);

        assertFalse(oa.isAuthorizedOrigin(1, to), "removed origin is seated again");
        assertFalse(oa.isAuthorizedOrigin(1, from));
        assertEq(oa.getOrigins(1).length, 0);
        assertEq(oa.assignedNamespaceCount(), 0);
    }

    /// A removal of the old address follows a migration and a prune to the
    /// seat, and the event names the address that lost it.
    function test_removeOrigin_ofOldAddressUnseatsMigratedSeat() public {
        OriginAssignment oa = _seatFrom(1);
        _migrate();
        oa.pruneInactiveOrigin(1, from);
        address publisher = makeAddr("publisher");

        vm.expectEmit(true, true, true, true, address(oa));
        emit OriginAssignment.OriginRemoved(1, to, publisher);
        vm.prank(publisher);
        oa.removeOrigin(1, from);

        assertFalse(oa.isAuthorizedOrigin(1, to));
        assertEq(oa.getOrigins(1).length, 0);
        assertEq(oa.assignedNamespaceCount(), 0);
    }

    /// A move and a prune ahead of a removal that names the seated address
    /// do not save the seat: the removal follows one hop to it.
    function test_removeOrigin_ofSeatedAddressSurvivesOneMoreMove() public {
        OriginAssignment oa = _seatFrom(1);
        _migrate();
        oa.pruneInactiveOrigin(1, from);
        uint256 thirdPk = 0xF00D;
        address third = vm.addr(thirdPk);
        bytes memory sig = _accept(thirdPk, to, third);
        vm.prank(to);
        registry.migrate(third, sig);
        oa.pruneInactiveOrigin(1, to);
        address publisher = makeAddr("publisher");

        vm.expectEmit(true, true, true, true, address(oa));
        emit OriginAssignment.OriginRemoved(1, third, publisher);
        vm.prank(publisher);
        oa.removeOrigin(1, to);

        assertFalse(oa.isAuthorizedOrigin(1, third));
        assertEq(oa.getOrigins(1).length, 0);
    }
}
