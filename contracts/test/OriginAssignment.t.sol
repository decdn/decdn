// SPDX-License-Identifier: MIT
pragma solidity 0.8.28;

import { Test, Vm } from "forge-std/Test.sol";
import { IAccessControl } from "@openzeppelin/contracts/access/IAccessControl.sol";

import { OriginAssignment } from "../src/OriginAssignment.sol";
import { GovernedAccessControl } from "../src/GovernedAccessControl.sol";
import { ManualVettingPolicy } from "../src/ManualVettingPolicy.sol";
import { IPublisherRegistryOwnership } from "../src/interfaces/IPublisherRegistryOwnership.sol";
import { IVettingPolicy } from "../src/interfaces/IVettingPolicy.sol";
import { MockOperatorRegistry } from "./mocks/MockOperatorRegistry.sol";

/// A policy that vets nobody — used to prove `setVettingPolicy` changes the
/// decision `addOrigin` reads.
contract RejectAllVettingPolicy is IVettingPolicy {
    function isVetted(address) external pure returns (bool) {
        return false;
    }
}

contract MockPublisherRegistry is IPublisherRegistryOwnership {
    mapping(uint256 => address) internal _owner;
    mapping(address => uint256) internal _count;

    function setOwner(uint256 ns, address o) external {
        _owner[ns] = o;
    }

    function setNamespaceCount(address publisher, uint256 n) external {
        _count[publisher] = n;
    }

    function ownerOf(uint256 ns) external view override returns (address) {
        return _owner[ns];
    }

    function namespaceCount(address publisher) external view override returns (uint256) {
        return _count[publisher];
    }
}

contract OriginAssignmentTest is Test {
    MockOperatorRegistry internal opReg;
    MockPublisherRegistry internal registry;
    ManualVettingPolicy internal policy;
    OriginAssignment internal oa;

    address internal admin = address(0xA11CE);
    address internal publisher = address(0xBEEF);
    address internal stranger = address(0x5747A);
    address internal opA = address(0xA);
    address internal opB = address(0xB);
    address internal opC = address(0xC);

    uint256 internal constant NS = 1;
    bytes32 internal constant GOVERNANCE_ROLE = keccak256("GOVERNANCE_ROLE");
    bytes32 internal constant FOUNDATION_ROLE = keccak256("FOUNDATION_ROLE");

    /// @dev Holds `GOVERNANCE_ROLE` only. `admin` also holds `FOUNDATION_ROLE`
    ///      and plays the foundation in these tests.
    address internal gov = address(0x60F);

    function setUp() public {
        opReg = new MockOperatorRegistry(7 days);
        registry = new MockPublisherRegistry();
        // admin holds GOVERNANCE_ROLE and, as `initialVetter`, VETTER_ROLE — so it
        // can vet directly in these origin-plane tests.
        policy = new ManualVettingPolicy(admin, admin);

        oa = new OriginAssignment(opReg, registry, IVettingPolicy(address(policy)), admin);
        vm.startPrank(admin);
        oa.grantRole(FOUNDATION_ROLE, admin);
        oa.grantRole(GOVERNANCE_ROLE, gov);
        policy.grantRole(FOUNDATION_ROLE, admin);
        vm.stopPrank();

        registry.setOwner(NS, publisher);
        registry.setNamespaceCount(publisher, 1);
        opReg.setRegistered(opA, true);
        opReg.setRegistered(opB, true);
        opReg.setRegistered(opC, true);

        vm.warp(1_000_000);
    }

    /// Vet via the installed policy — the fast setup for the origin-plane tests,
    /// which are about seating, not about how the wallet got vetted.
    function _vet(address p) internal {
        vm.prank(admin);
        policy.setVetted(p, true);
    }

    /// Un-vet via the installed policy.
    function _unvet(address p) internal {
        vm.prank(admin);
        policy.setVetted(p, false);
    }

    function _seat(address operator) internal {
        vm.prank(publisher);
        oa.addOrigin(NS, operator);
    }

    /// A vetted publisher with two origins seated — the starting state for the
    /// removal, prune, and enumeration tests.
    function _vetAndSeatBoth() internal {
        _vet(publisher);
        _seat(opA);
        _seat(opB);
    }

    // -----------------------------------------------------------------
    // Vetting policy — the swappable seam
    // -----------------------------------------------------------------

    /// `addOrigin` reads the installed policy's decision, not a stored bool.
    function test_addOrigin_usesPolicyDecision() public {
        vm.prank(publisher);
        vm.expectRevert(abi.encodeWithSelector(OriginAssignment.PublisherNotVetted.selector, publisher));
        oa.addOrigin(NS, opA);

        _vet(publisher);
        _seat(opA);
        assertTrue(oa.isAuthorizedOrigin(NS, opA));
    }

    /// The passthrough getter mirrors the installed policy.
    function test_isVettedPublisher_reflectsPolicy() public {
        assertFalse(oa.isVettedPublisher(publisher));
        _vet(publisher);
        assertTrue(oa.isVettedPublisher(publisher));
    }

    /// Swapping the policy changes the decision for FUTURE seating: a publisher
    /// vetted under the old policy can no longer seat once a reject-all policy is
    /// installed. Already-seated origins are untouched (bounded-work invariant).
    function test_setVettingPolicy_swapsTheDecision() public {
        _vet(publisher);
        _seat(opA);

        RejectAllVettingPolicy rejectAll = new RejectAllVettingPolicy();
        vm.expectEmit(true, true, true, true);
        emit OriginAssignment.VettingPolicyUpdated(address(policy), address(rejectAll));
        vm.prank(admin);
        oa.setVettingPolicy(IVettingPolicy(address(rejectAll)));

        assertFalse(oa.isVettedPublisher(publisher), "the new policy vets nobody");
        vm.prank(publisher);
        vm.expectRevert(abi.encodeWithSelector(OriginAssignment.PublisherNotVetted.selector, publisher));
        oa.addOrigin(NS, opB);

        assertTrue(oa.isAuthorizedOrigin(NS, opA), "the seated origin is untouched by the swap");
    }

    function test_setVettingPolicy_rejectsZero() public {
        vm.prank(admin);
        vm.expectRevert(OriginAssignment.ZeroAddress.selector);
        oa.setVettingPolicy(IVettingPolicy(address(0)));
    }

    /// An EOA (or not-yet-deployed address) is rejected: pointing the policy at
    /// one would make addOrigin revert on the isVetted ABI decode instead.
    function test_setVettingPolicy_rejectsNonContract() public {
        address eoa = address(0xE0A);
        vm.prank(admin);
        vm.expectRevert(abi.encodeWithSelector(OriginAssignment.VettingPolicyNotAContract.selector, eoa));
        oa.setVettingPolicy(IVettingPolicy(eoa));
    }

    /// The constructor applies the same contract guard to the genesis policy.
    function test_constructor_rejectsNonContractPolicy() public {
        address eoa = address(0xE0A);
        vm.expectRevert(abi.encodeWithSelector(OriginAssignment.VettingPolicyNotAContract.selector, eoa));
        new OriginAssignment(opReg, registry, IVettingPolicy(eoa), admin);
    }

    // -----------------------------------------------------------------
    // addOrigin
    // -----------------------------------------------------------------

    function test_addOrigin_seatsInstantly() public {
        _vet(publisher);

        vm.expectEmit(true, true, true, true);
        emit OriginAssignment.OriginAdded(NS, opA, publisher);
        vm.prank(publisher);
        oa.addOrigin(NS, opA);

        assertTrue(oa.isAuthorizedOrigin(NS, opA));
        assertEq(oa.getOrigins(NS).length, 1);
    }

    function test_addOrigin_revertsNonOwner() public {
        _vet(stranger);
        vm.prank(stranger);
        vm.expectRevert(abi.encodeWithSelector(OriginAssignment.NotNamespaceOwner.selector, NS, stranger));
        oa.addOrigin(NS, opA);
    }

    function test_addOrigin_revertsUnregisteredOperator() public {
        _vet(publisher);
        opReg.setRegistered(opA, false);
        vm.prank(publisher);
        vm.expectRevert(abi.encodeWithSelector(OriginAssignment.OperatorNotRegistered.selector, opA));
        oa.addOrigin(NS, opA);
    }

    /// Seating reads registration only: an origin that holds no deposit and
    /// does not participate in any epoch still seats.
    function test_addOrigin_seatsRegisteredOriginWithoutDeposit() public {
        address origin = address(0x0D);
        opReg.setRegistered(origin, true);
        assertFalse(opReg.isParticipating(origin, uint64(block.timestamp / 7 days)), "not participating");
        _vet(publisher);
        _seat(origin);
        assertTrue(oa.isAuthorizedOrigin(NS, origin));
    }

    function test_addOrigin_revertsAlreadySeated() public {
        _vet(publisher);
        _seat(opA);
        vm.prank(publisher);
        vm.expectRevert(abi.encodeWithSelector(OriginAssignment.DuplicateOperator.selector, opA));
        oa.addOrigin(NS, opA);
    }

    /// At cap, a re-add of an ALREADY-SEATED operator must still report the
    /// duplicate — ADR 011 § Edge cases states that unconditionally, and
    /// `TooManyOrigins` would name a count the set never reaches.
    function test_addOrigin_duplicateOutranksCapWhenFull() public {
        _vet(publisher);
        _seatFull();

        vm.prank(publisher);
        vm.expectRevert(abi.encodeWithSelector(OriginAssignment.DuplicateOperator.selector, address(0x1000)));
        oa.addOrigin(NS, address(0x1000));
    }

    function test_addOrigin_revertsAtCap() public {
        _vet(publisher);
        _seatFull();
        assertEq(oa.MAX_ORIGINS_PER_NAMESPACE(), 10);

        vm.prank(publisher);
        vm.expectRevert(abi.encodeWithSelector(OriginAssignment.TooManyOrigins.selector, uint256(11), uint256(10)));
        oa.addOrigin(NS, opB);
    }

    /// @dev Seat ten registered operators, filling the namespace.
    function _seatFull() internal {
        for (uint160 i = 0; i < 10; i++) {
            address op = address(0x1000 + i);
            opReg.setRegistered(op, true);
            _seat(op);
        }
    }

    /// The #1107 regression, stated as an invariant: seating B validates B and
    /// nothing else. A live origin A that has deregistered cannot block the
    /// publisher from adding a redundant origin.
    function test_addOrigin_deltaSeatIsIndependentOfLiveOriginState() public {
        _vet(publisher);
        _seat(opA);

        opReg.setRegistered(opA, false);

        _seat(opB);

        assertTrue(oa.isAuthorizedOrigin(NS, opB), "B seats despite A's state");
        assertTrue(oa.isAuthorizedOrigin(NS, opA), "A is untouched, not re-validated");
    }

    /// Un-vetting is a proactive backstop on FUTURE seating. Already-seated
    /// origins stay until an explicit removal or a blacklist prune — evicting
    /// them here would be unbounded in the publisher's namespace count.
    function test_unvetBlocksNewOriginsButKeepsSeatedOnes() public {
        _vet(publisher);
        _seat(opA);

        _unvet(publisher);

        vm.prank(publisher);
        vm.expectRevert(abi.encodeWithSelector(OriginAssignment.PublisherNotVetted.selector, publisher));
        oa.addOrigin(NS, opB);

        assertTrue(oa.isAuthorizedOrigin(NS, opA), "the seated origin keeps serving");

        // The publisher can still unseat, and governance can force it.
        vm.prank(admin);
        oa.removeOrigin(NS, opA);
        assertFalse(oa.isAuthorizedOrigin(NS, opA));
    }

    // -----------------------------------------------------------------
    // namespace 0 (NO_NAMESPACE) is unassignable and authorizes nothing
    // -----------------------------------------------------------------

    /// Namespace 0 is the `NO_NAMESPACE` sentinel: it has no publisher
    /// (`ownerOf(0) == address(0)`), so it can never be seated an origin, and both
    /// origin views resolve to empty for it. This is the on-chain half of the
    /// invariant the node's pull-through gate and origin directory rely on (ADR 002
    /// §Namespace 0).
    function test_namespaceZero_isUnassignableAndHasNoOrigins() public {
        // Even a vetted publisher cannot seat namespace 0 — the registry owns it
        // to nobody, so the ownership check rejects every caller.
        _vet(publisher);
        vm.prank(publisher);
        vm.expectRevert(abi.encodeWithSelector(OriginAssignment.NotNamespaceOwner.selector, uint256(0), publisher));
        oa.addOrigin(0, opA);

        // And both origin views are empty/false for namespace 0.
        assertEq(oa.getOrigins(0).length, 0);
        assertFalse(oa.isAuthorizedOrigin(0, opA));
    }

    // -----------------------------------------------------------------
    // removeOrigin / pruneInactiveOrigin
    // -----------------------------------------------------------------

    function test_removeOrigin_byPublisherAndGovernance() public {
        _vetAndSeatBoth();

        vm.expectEmit(true, true, true, true);
        emit OriginAssignment.OriginRemoved(NS, opA, publisher);
        vm.prank(publisher);
        oa.removeOrigin(NS, opA);
        assertFalse(oa.isAuthorizedOrigin(NS, opA));

        vm.expectEmit(true, true, true, true);
        emit OriginAssignment.OriginRemoved(NS, opB, admin);
        vm.prank(admin);
        oa.removeOrigin(NS, opB);
        assertFalse(oa.isAuthorizedOrigin(NS, opB));
    }

    function test_removeOrigin_revertsForThirdParty() public {
        _vetAndSeatBoth();
        vm.prank(stranger);
        vm.expectRevert(abi.encodeWithSelector(OriginAssignment.NotNamespaceOwner.selector, NS, stranger));
        oa.removeOrigin(NS, opA);
    }

    function test_removeOrigin_revertsNonMember() public {
        vm.prank(admin);
        vm.expectRevert(abi.encodeWithSelector(OriginAssignment.NotAuthorizedOrigin.selector, NS, opC));
        oa.removeOrigin(NS, opC);
    }

    /// Seat `opA`, migrate it to `to`, and prune it, so the seat moves to `to`.
    function _seatAndMigrate(address to) internal {
        _vet(publisher);
        _seat(opA);
        opReg.setRegistered(opA, false);
        opReg.setMigratedTo(opA, to);
        vm.prank(stranger);
        oa.pruneInactiveOrigin(NS, opA);
    }

    /// An operator that migrates and prunes its own seat ahead of a removal
    /// still loses the seat: the removal follows the `migratedTo` chain.
    function test_removeOrigin_followsMigratedSeat() public {
        address opD = address(0xD);
        opReg.setRegistered(opD, true);
        _seatAndMigrate(opD);
        assertTrue(oa.isAuthorizedOrigin(NS, opD));

        vm.expectEmit(true, true, true, true);
        emit OriginAssignment.OriginRemoved(NS, opD, admin);
        vm.prank(admin);
        oa.removeOrigin(NS, opA);

        assertFalse(oa.isAuthorizedOrigin(NS, opD));
        assertEq(oa.getOrigins(NS).length, 0);
        assertEq(oa.assignedNamespaceCount(), 0);
    }

    /// The removal follows a chain of two migrations to the seated address.
    function test_removeOrigin_followsMigrationChain() public {
        address opD = address(0xD);
        address opE = address(0xE);
        opReg.setMigratedTo(opD, opE);
        opReg.setRegistered(opE, true);
        _seatAndMigrate(opD);
        assertTrue(oa.isAuthorizedOrigin(NS, opE));

        vm.expectEmit(true, true, true, true);
        emit OriginAssignment.OriginRemoved(NS, opE, admin);
        vm.prank(admin);
        oa.removeOrigin(NS, opA);

        assertFalse(oa.isAuthorizedOrigin(NS, opE));
        assertEq(oa.getOrigins(NS).length, 0);
    }

    /// The publisher's removal follows the chain too.
    function test_removeOrigin_publisherFollowsMigratedSeat() public {
        address opD = address(0xD);
        opReg.setRegistered(opD, true);
        _seatAndMigrate(opD);

        vm.expectEmit(true, true, true, true);
        emit OriginAssignment.OriginRemoved(NS, opD, publisher);
        vm.prank(publisher);
        oa.removeOrigin(NS, opA);

        assertFalse(oa.isAuthorizedOrigin(NS, opD));
    }

    /// The removal unseats the first seated address on the chain, not the
    /// chain end.
    function test_removeOrigin_unseatsFirstSeatedAddressMidChain() public {
        address opD = address(0xD);
        address opE = address(0xE);
        opReg.setRegistered(opD, true);
        _seatAndMigrate(opD);
        opReg.setRegistered(opD, false);
        opReg.setMigratedTo(opD, opE);
        opReg.setRegistered(opE, true);

        vm.expectEmit(true, true, true, true);
        emit OriginAssignment.OriginRemoved(NS, opD, admin);
        vm.prank(admin);
        oa.removeOrigin(NS, opA);

        assertFalse(oa.isAuthorizedOrigin(NS, opD));
        assertFalse(oa.isAuthorizedOrigin(NS, opE));
        assertEq(oa.getOrigins(NS).length, 0);
        assertEq(oa.assignedNamespaceCount(), 0);
    }

    /// A seated operator with a pending migration loses its own seat, and the
    /// call reads no chain.
    function test_removeOrigin_unseatsNamedOperatorBeforeWalking() public {
        address opD = address(0xD);
        _vet(publisher);
        _seat(opA);
        opReg.setMigratedTo(opA, opD);
        opReg.setRegistered(opD, true);

        vm.expectCall(address(opReg), abi.encodeCall(opReg.migratedTo, (opA)), 0);
        vm.expectEmit(true, true, true, true);
        emit OriginAssignment.OriginRemoved(NS, opA, admin);
        vm.prank(admin);
        oa.removeOrigin(NS, opA);

        assertFalse(oa.isAuthorizedOrigin(NS, opA));
        assertEq(oa.assignedNamespaceCount(), 0);
    }

    /// A chain that reaches no seated address reverts and names the address
    /// the caller gave.
    function test_removeOrigin_revertsWhenChainHoldsNoSeat() public {
        address opD = address(0xD);
        opReg.setRegistered(opD, true);
        _seatAndMigrate(opD);
        vm.prank(publisher);
        oa.removeOrigin(NS, opD);

        vm.prank(admin);
        vm.expectRevert(abi.encodeWithSelector(OriginAssignment.NotAuthorizedOrigin.selector, NS, opA));
        oa.removeOrigin(NS, opA);

        vm.prank(admin);
        vm.expectRevert(abi.encodeWithSelector(OriginAssignment.NotAuthorizedOrigin.selector, NS, opC));
        oa.removeOrigin(NS, opC);
    }

    function test_prune_removesUnregisteredOperator() public {
        _vetAndSeatBoth();

        // A seated operator leaves the registry.
        opReg.setRegistered(opA, false);
        // Permissionless — any caller.
        vm.expectEmit(true, true, true, true);
        emit OriginAssignment.InactiveOriginPruned(NS, opA, stranger);
        vm.prank(stranger);
        oa.pruneInactiveOrigin(NS, opA);
        assertFalse(oa.isAuthorizedOrigin(NS, opA));
    }

    function test_prune_revertsWhenStillRegistered() public {
        _vetAndSeatBoth();
        // opA is still registered, so a caller cannot grief by pruning it.
        vm.prank(stranger);
        vm.expectRevert(abi.encodeWithSelector(OriginAssignment.OperatorStillRegistered.selector, opA));
        oa.pruneInactiveOrigin(NS, opA);
    }

    /// A registered origin that does not participate is no prune target.
    function test_prune_revertsForRegisteredNonParticipatingOrigin() public {
        _vetAndSeatBoth();
        opReg.set(opA, false, 0);
        assertTrue(opReg.isRegistered(opA));
        vm.prank(stranger);
        vm.expectRevert(abi.encodeWithSelector(OriginAssignment.OperatorStillRegistered.selector, opA));
        oa.pruneInactiveOrigin(NS, opA);
    }

    function test_prune_revertsForUnseatedUnregisteredOperator() public {
        _vetAndSeatBoth();
        // opC was never seated; even unregistered, prune has nothing to remove.
        opReg.setRegistered(opC, false);
        vm.prank(stranger);
        vm.expectRevert(abi.encodeWithSelector(OriginAssignment.NotAuthorizedOrigin.selector, NS, opC));
        oa.pruneInactiveOrigin(NS, opC);
    }

    /// The operator migrated, so the prune moves its seat to the registered
    /// successor.
    function test_prune_reseatsRegisteredSuccessor() public {
        _vet(publisher);
        _seat(opA);
        address opD = address(0xD);
        opReg.setRegistered(opA, false);
        opReg.setMigratedTo(opA, opD);
        opReg.setRegistered(opD, true);

        vm.expectEmit(true, true, true, true);
        emit OriginAssignment.OriginMigrated(NS, opA, opD, stranger);
        vm.prank(stranger);
        oa.pruneInactiveOrigin(NS, opA);

        assertFalse(oa.isAuthorizedOrigin(NS, opA));
        assertTrue(oa.isAuthorizedOrigin(NS, opD));
        assertEq(oa.getOrigins(NS).length, 1);
        assertEq(oa.assignedNamespaceCount(), 1, "namespace stays assigned");
    }

    /// The seat follows a chain of migrations to its registered end.
    function test_prune_followsMigrationChain() public {
        _vet(publisher);
        _seat(opA);
        address opD = address(0xD);
        address opE = address(0xE);
        opReg.setRegistered(opA, false);
        opReg.setMigratedTo(opA, opD);
        opReg.setMigratedTo(opD, opE);
        opReg.setRegistered(opE, true);

        vm.expectEmit(true, true, true, true);
        emit OriginAssignment.OriginMigrated(NS, opA, opE, stranger);
        vm.prank(stranger);
        oa.pruneInactiveOrigin(NS, opA);

        assertFalse(oa.isAuthorizedOrigin(NS, opD));
        assertTrue(oa.isAuthorizedOrigin(NS, opE));
        assertEq(oa.getOrigins(NS).length, 1);
    }

    /// A successor that has since left the registry takes no seat, and the
    /// last seat's prune still withdraws the namespace.
    function test_prune_dropsWhenSuccessorUnregistered() public {
        _vet(publisher);
        _seat(opA);
        address opD = address(0xD);
        opReg.setRegistered(opA, false);
        opReg.setMigratedTo(opA, opD);

        vm.expectEmit(true, true, true, true);
        emit OriginAssignment.InactiveOriginPruned(NS, opA, stranger);
        vm.prank(stranger);
        oa.pruneInactiveOrigin(NS, opA);

        assertFalse(oa.isAuthorizedOrigin(NS, opD));
        assertEq(oa.getOrigins(NS).length, 0);
        assertEq(oa.assignedNamespaceCount(), 0);
    }

    /// A chain whose end has left the registry moves no seat: the prune
    /// removes it, and the last seat withdraws the namespace.
    function test_prune_dropsWhenChainEndUnregistered() public {
        _vet(publisher);
        _seat(opA);
        address opD = address(0xD);
        address opE = address(0xE);
        opReg.setRegistered(opA, false);
        opReg.setMigratedTo(opA, opD);
        opReg.setMigratedTo(opD, opE);

        vm.expectEmit(true, true, true, true);
        emit OriginAssignment.InactiveOriginPruned(NS, opA, stranger);
        vm.prank(stranger);
        oa.pruneInactiveOrigin(NS, opA);

        assertEq(oa.getOrigins(NS).length, 0);
        assertEq(oa.assignedNamespaceCount(), 0);
    }

    /// The operator's `migrate` moves the seat, not the publisher, so a
    /// publisher that lost its vetting does not strand the seat.
    function test_prune_reseatsAfterPublisherUnvetted() public {
        _vet(publisher);
        _seat(opA);
        _unvet(publisher);
        address opD = address(0xD);
        opReg.setRegistered(opA, false);
        opReg.setMigratedTo(opA, opD);
        opReg.setRegistered(opD, true);

        vm.expectEmit(true, true, true, true);
        emit OriginAssignment.OriginMigrated(NS, opA, opD, stranger);
        vm.prank(stranger);
        oa.pruneInactiveOrigin(NS, opA);

        assertTrue(oa.isAuthorizedOrigin(NS, opD));
    }

    /// A successor the publisher already seated keeps its one seat; the old
    /// address goes.
    function test_prune_successorAlreadySeated() public {
        _vetAndSeatBoth();
        opReg.setRegistered(opA, false);
        opReg.setMigratedTo(opA, opB);

        vm.expectEmit(true, true, true, true);
        emit OriginAssignment.InactiveOriginPruned(NS, opA, stranger);
        vm.prank(stranger);
        oa.pruneInactiveOrigin(NS, opA);

        assertTrue(oa.isAuthorizedOrigin(NS, opB));
        assertEq(oa.getOrigins(NS).length, 1);
    }

    /// The move swaps one seat for another, so a full set still takes it.
    function test_prune_reseatsAtCap() public {
        _vet(publisher);
        _seatFull();
        address opD = address(0xD);
        address first = address(0x1000);
        opReg.setRegistered(first, false);
        opReg.setMigratedTo(first, opD);
        opReg.setRegistered(opD, true);

        oa.pruneInactiveOrigin(NS, first);

        assertTrue(oa.isAuthorizedOrigin(NS, opD));
        assertEq(oa.getOrigins(NS).length, 10);
    }

    /// Seating the end of a two-hop chain drops the seat of the address the
    /// chain starts at, so one operator never holds two seats.
    function test_addOrigin_dropsSeatOfTwoHopPredecessor() public {
        _vet(publisher);
        _seat(opA);
        address opD = address(0xD);
        address opE = address(0xE);
        opReg.setRegistered(opA, false);
        opReg.setMigratedTo(opA, opD);
        opReg.setMigratedTo(opD, opE);
        opReg.setRegistered(opE, true);

        vm.expectEmit(true, true, true, true);
        emit OriginAssignment.InactiveOriginPruned(NS, opA, publisher);
        vm.expectEmit(true, true, true, true);
        emit OriginAssignment.OriginAdded(NS, opE, publisher);
        _seat(opE);

        address[] memory seats = oa.getOrigins(NS);
        assertEq(seats.length, 1);
        assertEq(seats[0], opE);
        assertEq(oa.assignedNamespaceCount(), 1);
    }

    /// The dropped predecessor frees its slot first, so a full set takes the
    /// address it migrated to.
    function test_addOrigin_atCapTakesSuccessorOfSeatedAddress() public {
        _vet(publisher);
        _seatFull();
        address opD = address(0xD);
        address first = address(0x1000);
        opReg.setRegistered(first, false);
        opReg.setMigratedTo(first, opD);
        opReg.setRegistered(opD, true);

        vm.expectEmit(true, true, true, true);
        emit OriginAssignment.InactiveOriginPruned(NS, first, publisher);
        _seat(opD);

        assertTrue(oa.isAuthorizedOrigin(NS, opD));
        assertFalse(oa.isAuthorizedOrigin(NS, first));
        assertEq(oa.getOrigins(NS).length, 10);
    }

    /// A seat whose chain ends at a different address stays seated, and the
    /// add emits no `InactiveOriginPruned`.
    function test_addOrigin_keepsSeatsWhoseChainEndsElsewhere() public {
        _vetAndSeatBoth();
        address opD = address(0xD);
        opReg.setRegistered(opA, false);
        opReg.setMigratedTo(opA, opD);
        opReg.setRegistered(opD, true);

        vm.recordLogs();
        _seat(opC);

        assertEq(_countPruned(), 0);
        assertTrue(oa.isAuthorizedOrigin(NS, opA));
        assertTrue(oa.isAuthorizedOrigin(NS, opB));
        assertTrue(oa.isAuthorizedOrigin(NS, opC));
        assertEq(oa.getOrigins(NS).length, 3);
    }

    /// A full set whose migrated seat ends elsewhere frees no slot, so an
    /// unrelated add still meets the cap and the seat stays.
    function test_addOrigin_atCapRevertsWhenNoSeatChainsToOperator() public {
        _vet(publisher);
        _seatFull();
        address opD = address(0xD);
        address first = address(0x1000);
        opReg.setRegistered(first, false);
        opReg.setMigratedTo(first, opD);
        opReg.setRegistered(opD, true);

        vm.prank(publisher);
        vm.expectRevert(abi.encodeWithSelector(OriginAssignment.TooManyOrigins.selector, uint256(11), uint256(10)));
        oa.addOrigin(NS, opB);

        assertTrue(oa.isAuthorizedOrigin(NS, first));
    }

    /// One add drops every seat whose chain ends at the operator, a seated
    /// middle hop included, and keeps the rest. The registry never lets two
    /// chains share an end, but the loop must not stop after one drop or
    /// skip the address a removal swaps in.
    function test_addOrigin_dropsEveryPredecessorInOneCall() public {
        _vet(publisher);
        address opD = address(0xD);
        address opE = address(0xE);
        opReg.setRegistered(opD, true);
        _seat(opA);
        _seat(opB);
        _seat(opC);
        _seat(opD);
        opReg.setRegistered(opA, false);
        opReg.setRegistered(opC, false);
        opReg.setRegistered(opD, false);
        opReg.setMigratedTo(opA, opD);
        opReg.setMigratedTo(opD, opE);
        opReg.setMigratedTo(opC, opE);
        opReg.setRegistered(opE, true);

        vm.recordLogs();
        _seat(opE);

        assertEq(_countPruned(), 3);
        assertTrue(oa.isAuthorizedOrigin(NS, opB));
        assertTrue(oa.isAuthorizedOrigin(NS, opE));
        assertEq(oa.getOrigins(NS).length, 2);
    }

    /// @dev The `InactiveOriginPruned` events since `vm.recordLogs`.
    function _countPruned() internal view returns (uint256 n) {
        Vm.Log[] memory logs = vm.getRecordedLogs();
        for (uint256 i = 0; i < logs.length; ++i) {
            if (logs[i].topics[0] == OriginAssignment.InactiveOriginPruned.selector) ++n;
        }
    }

    // -----------------------------------------------------------------
    // Foundation setter
    // -----------------------------------------------------------------

    /// ADR 011 § Contract promises the setter emits its update event. A swapped
    /// old/new argument would ship silently without this payload check.
    function test_setVettingPolicy_emitsOldThenNew() public {
        RejectAllVettingPolicy rejectAll = new RejectAllVettingPolicy();
        vm.expectEmit(true, true, true, true);
        emit OriginAssignment.VettingPolicyUpdated(address(policy), address(rejectAll));
        vm.prank(admin);
        oa.setVettingPolicy(IVettingPolicy(address(rejectAll)));
    }

    /// `setVettingPolicy` needs `FOUNDATION_ROLE`. A stranger and a
    /// `GOVERNANCE_ROLE`-only account are both denied.
    function test_setVettingPolicy_onlyFoundation() public {
        RejectAllVettingPolicy rejectAll = new RejectAllVettingPolicy();
        vm.prank(stranger);
        vm.expectRevert(
            abi.encodeWithSelector(IAccessControl.AccessControlUnauthorizedAccount.selector, stranger, FOUNDATION_ROLE)
        );
        oa.setVettingPolicy(IVettingPolicy(address(rejectAll)));
        vm.prank(gov);
        vm.expectRevert(
            abi.encodeWithSelector(IAccessControl.AccessControlUnauthorizedAccount.selector, gov, FOUNDATION_ROLE)
        );
        oa.setVettingPolicy(IVettingPolicy(address(rejectAll)));
    }

    /// The governance branch of `removeOrigin` belongs to the foundation, not
    /// to a `GOVERNANCE_ROLE`-only account.
    function test_removeOrigin_governanceOnlyDenied() public {
        _vetAndSeatBoth();
        vm.prank(gov);
        vm.expectRevert(abi.encodeWithSelector(OriginAssignment.NotNamespaceOwner.selector, NS, gov));
        oa.removeOrigin(NS, opA);
    }

    /// A `GOVERNANCE_ROLE`-only account cannot lift a suspension.
    function test_lift_governanceOnlyDenied() public {
        _grantEmergency();
        _suspend(NS);
        vm.prank(gov);
        vm.expectRevert(abi.encodeWithSelector(OriginAssignment.NotFoundationOrEmergency.selector, gov));
        oa.liftSuspension(NS);
    }

    /// `FOUNDATION_ROLE` is administered by `GOVERNANCE_ROLE`.
    function test_foundationRole_isGovernanceAdministered() public view {
        assertEq(oa.getRoleAdmin(FOUNDATION_ROLE), GOVERNANCE_ROLE);
    }

    /// `isVettedPublisher` is a public mapping, so `InterfaceFreeze` cannot
    /// freeze its selector the way it freezes real functions — a rename there
    /// compiles fine. The Rust `sol!` binding and the e2e fixtures both bind this
    /// getter by hand, and a silent rename would mis-decode against a live
    /// deployment, which only the anvil job would catch. Probe the deployed ABI
    /// directly so the cheap gate catches it.
    function test_publicGetters_matchTheFrozenAbi() public {
        _vet(publisher);
        (bool ok, bytes memory ret) =
            address(oa).staticcall(abi.encodeWithSelector(bytes4(keccak256("isVettedPublisher(address)")), publisher));
        assertTrue(ok, "isVettedPublisher(address) must exist at the frozen selector");
        assertTrue(abi.decode(ret, (bool)), "and must answer for a vetted publisher");

        // Same situation, same reason: a public variable bound by hand in
        // `crates/e2e/src/bindings.rs`.
        (ok, ret) = address(oa).staticcall(abi.encodeWithSelector(bytes4(keccak256("vettingPolicy()"))));
        assertTrue(ok, "vettingPolicy() must exist at the frozen selector");
        assertEq(abi.decode(ret, (address)), address(policy), "and must answer the installed policy");
    }

    /// Event topic0s, frozen. `InterfaceFreeze` pins function selectors, so
    /// nothing there covers events. The Rust `sol!` binding mirrors these events
    /// by hand, and the CLI reads the unseated operator from the `OriginRemoved`
    /// log, which a drifted signature makes unfindable. Topic0 does not cover
    /// which fields are `indexed`. Without this the only gate is the anvil e2e.
    function test_eventTopics_frozen() public pure {
        assertEq(
            OriginAssignment.OriginAdded.selector, keccak256("OriginAdded(uint256,address,address)"), "OriginAdded"
        );
        assertEq(
            OriginAssignment.OriginRemoved.selector,
            keccak256("OriginRemoved(uint256,address,address)"),
            "OriginRemoved"
        );
        assertEq(
            OriginAssignment.InactiveOriginPruned.selector,
            keccak256("InactiveOriginPruned(uint256,address,address)"),
            "InactiveOriginPruned"
        );
        assertEq(
            OriginAssignment.OriginMigrated.selector,
            keccak256("OriginMigrated(uint256,address,address,address)"),
            "OriginMigrated"
        );
        assertEq(
            OriginAssignment.VettingPolicyUpdated.selector,
            keccak256("VettingPolicyUpdated(address,address)"),
            "VettingPolicyUpdated"
        );
    }

    // -----------------------------------------------------------------
    // Namespace enumeration
    // -----------------------------------------------------------------
    //
    // `getOrigins` reads the membership of one namespace. `assignedOrigins`
    // enumerates the key set with each id's membership, so a consumer reads
    // every seat without a call for each namespace.

    /// The ids of one `assignedOrigins` page.
    function _ids(uint256 offset, uint256 limit) internal view returns (uint256[] memory ids) {
        (ids,) = oa.assignedOrigins(offset, limit);
    }

    /// Nothing seated yet enumerates as empty rather than reverting.
    function test_assignedOrigins_emptyBeforeAnySeat() public view {
        assertEq(oa.assignedNamespaceCount(), 0);
        assertEq(_ids(0, 10).length, 0);
    }

    /// The namespace enters the index on its 0→1 transition — the first seat.
    function test_assignedOrigins_seatedOnFirstOrigin() public {
        _vet(publisher);
        assertEq(oa.assignedNamespaceCount(), 0, "vetting alone seats nothing");

        _seat(opA);

        assertEq(oa.assignedNamespaceCount(), 1);
        assertEq(_ids(0, 10)[0], NS);
    }

    /// The key set tracks "has origins", not "was ever assigned": a second seat
    /// does not duplicate the key, it survives removal of one operator, and is
    /// withdrawn only when the last one goes.
    function test_assignedOrigins_withdrawnOnlyWhenSetEmpties() public {
        _vetAndSeatBoth();
        assertEq(oa.assignedNamespaceCount(), 1, "two seats, one key");

        vm.prank(publisher);
        oa.removeOrigin(NS, opA);
        assertEq(oa.assignedNamespaceCount(), 1, "one operator remains");

        vm.prank(publisher);
        oa.removeOrigin(NS, opB);
        assertEq(oa.assignedNamespaceCount(), 0, "set is now empty");
        assertEq(oa.getOrigins(NS).length, 0);
    }

    /// The permissionless prune path must maintain the index too, or a fully
    /// pruned namespace would linger in the enumeration forever.
    function test_assignedOrigins_prunePathWithdrawsWhenEmptied() public {
        _vetAndSeatBoth();
        opReg.setRegistered(opA, false);
        opReg.setRegistered(opB, false);

        oa.pruneInactiveOrigin(NS, opA);
        assertEq(oa.assignedNamespaceCount(), 1);
        oa.pruneInactiveOrigin(NS, opB);
        assertEq(oa.assignedNamespaceCount(), 0);
    }

    /// Same pagination contract as the other enumeration views, including the
    /// `type(uint256).max` clamp.
    function test_assignedOrigins_pagination() public {
        _vet(publisher);
        registry.setNamespaceCount(publisher, 3);
        for (uint256 ns = 1; ns <= 3; ++ns) {
            registry.setOwner(ns, publisher);
            vm.prank(publisher);
            oa.addOrigin(ns, opA);
        }

        assertEq(oa.assignedNamespaceCount(), 3);
        assertEq(_ids(0, 2).length, 2);
        assertEq(_ids(2, 2).length, 1);
        assertEq(_ids(3, 1).length, 0);
        assertEq(_ids(0, 0).length, 0);
        assertEq(_ids(0, type(uint256).max).length, 3);
    }

    /// Removal is swap-and-pop, so paging after one is where an off-by-one drops
    /// a namespace — and a dropped id is a namespace whose origins the node
    /// never learns at bootstrap. Asserted as a SET: order is explicitly not
    /// stable across mutations.
    function test_assignedOrigins_pagesCorrectlyAfterARemoval() public {
        _vet(publisher);
        registry.setNamespaceCount(publisher, 3);
        for (uint256 ns = 1; ns <= 3; ++ns) {
            registry.setOwner(ns, publisher);
            vm.prank(publisher);
            oa.addOrigin(ns, opA);
        }

        vm.prank(publisher);
        oa.removeOrigin(2, opA);

        assertEq(oa.assignedNamespaceCount(), 2);
        uint256 first = _ids(0, 1)[0];
        uint256 second = _ids(1, 1)[0];
        assertTrue(first != second, "pages must not repeat an id");
        assertTrue(first == 1 || first == 3, "only 1 and 3 remain");
        assertTrue(second == 1 || second == 3, "only 1 and 3 remain");
        assertEq(_ids(2, 1).length, 0);
    }

    /// Every entry equals the `getOrigins` read of its id, a suspended
    /// namespace's empty one included, so a page stands for one read per id.
    function test_assignedOrigins_matchesGetOrigins() public {
        _vetAndSeatBoth();
        for (uint256 ns = 2; ns <= 3; ++ns) {
            registry.setOwner(ns, publisher);
            vm.prank(publisher);
            oa.addOrigin(ns, opC);
        }
        _grantEmergency();
        _suspend(2);

        (uint256[] memory ids, address[][] memory origins) = oa.assignedOrigins(0, 10);
        assertEq(ids.length, 3, "a suspended namespace stays enumerated");
        assertEq(origins.length, 3);
        for (uint256 i = 0; i < 3; ++i) {
            assertEq(ids[i], i + 1);
            assertEq(origins[i], oa.getOrigins(ids[i]));
        }
        assertEq(origins[0].length, 2);
        assertEq(origins[1].length, 0, "suspended seats do not count");
        assertEq(origins[2].length, 1);

        (ids, origins) = oa.assignedOrigins(2, 10);
        assertEq(ids.length, 1, "limit clamps to the tail");
        assertEq(ids[0], 3);
        assertEq(origins[0][0], opC);
    }

    /// A node's full page of full namespaces, read cold, stays below 10M gas,
    /// well inside the 50M an RPC provider commonly allows one `eth_call`.
    /// `nodePage` is the page the node and the CLI ask for
    /// (`ASSIGNED_ORIGINS_PAGE` in `crates/incentive`).
    function test_assignedOrigins_fullPageGas() public {
        uint256 nodePage = 256;
        uint256 cap = oa.MAX_ORIGINS_PER_NAMESPACE();
        _vet(publisher);
        for (uint256 ns = 1; ns <= nodePage; ++ns) {
            registry.setOwner(ns, publisher);
            for (uint256 i = 0; i < cap; ++i) {
                address op = address(uint160(ns * 1000 + i));
                opReg.setRegistered(op, true);
                vm.prank(publisher);
                oa.addOrigin(ns, op);
            }
        }

        vm.cool(address(oa));
        uint256 g = gasleft();
        (uint256[] memory ids, address[][] memory origins) = oa.assignedOrigins(0, nodePage);
        g -= gasleft();
        emit log_named_uint("assignedOrigins: gas of a full page", g);
        assertEq(ids.length, nodePage);
        assertEq(origins[nodePage - 1].length, cap);
        assertLt(g, 10_000_000);
    }

    // -----------------------------------------------------------------
    // Namespace suspension
    // -----------------------------------------------------------------

    address internal emergency = address(0xE111);
    bytes32 internal constant NOTICE = keccak256("notice");
    bytes32 internal constant EMERGENCY_ROLE = keccak256("EMERGENCY_ROLE");

    function _grantEmergency() internal {
        vm.prank(admin);
        oa.grantRole(EMERGENCY_ROLE, emergency);
    }

    function _suspend(uint256 ns) internal {
        vm.prank(emergency);
        oa.suspendNamespace(ns, NOTICE);
    }

    /// A suspension hides the seats from both reads the node uses, and keeps
    /// them in storage and in the namespace enumeration.
    function test_suspend_hidesSeatsForTheTerm() public {
        _vetAndSeatBoth();
        _grantEmergency();

        vm.expectEmit(true, true, true, true, address(oa));
        emit OriginAssignment.NamespaceSuspended(NS, uint64(block.timestamp) + 14 days, NOTICE, emergency);
        _suspend(NS);

        assertTrue(oa.isSuspended(NS));
        assertEq(oa.getOrigins(NS).length, 0, "suspended seats do not count");
        assertFalse(oa.isAuthorizedOrigin(NS, opA));
        assertEq(oa.assignedNamespaceCount(), 1, "the namespace stays enumerated");

        vm.warp(block.timestamp + 14 days - 1);
        assertEq(oa.getOrigins(NS).length, 0, "still suspended one second before the end");

        vm.warp(block.timestamp + 1);
        assertFalse(oa.isSuspended(NS));
        assertEq(oa.getOrigins(NS).length, 2, "the seats count again when the term ends");
        assertTrue(oa.isAuthorizedOrigin(NS, opA));
    }

    /// A prune during a suspension still moves the seat to the successor, and
    /// the moved seat counts once the term ends.
    function test_suspend_pruneMovesSeatInStorage() public {
        _vetAndSeatBoth();
        _grantEmergency();
        _suspend(NS);
        address opD = address(0xD);
        opReg.setRegistered(opA, false);
        opReg.setMigratedTo(opA, opD);
        opReg.setRegistered(opD, true);

        oa.pruneInactiveOrigin(NS, opA);
        assertFalse(oa.isAuthorizedOrigin(NS, opD), "suspended seats do not count");

        vm.warp(block.timestamp + 14 days);
        assertTrue(oa.isAuthorizedOrigin(NS, opD));
        assertFalse(oa.isAuthorizedOrigin(NS, opA));
    }

    /// A suspension of one namespace leaves the others alone.
    function test_suspend_scopesToOneNamespace() public {
        _vet(publisher);
        registry.setOwner(2, publisher);
        _seat(opA);
        vm.prank(publisher);
        oa.addOrigin(2, opA);
        _grantEmergency();

        _suspend(NS);

        assertFalse(oa.isAuthorizedOrigin(NS, opA));
        assertTrue(oa.isAuthorizedOrigin(2, opA));
        assertEq(oa.getOrigins(2).length, 1);
    }

    /// The emergency authority suspends a namespace once. Neither a lapse nor a
    /// lift gives it a second use.
    function test_suspend_oncePerNamespace() public {
        _vetAndSeatBoth();
        _grantEmergency();
        _suspend(NS);
        assertTrue(oa.emergencySuspensionUsed(NS));

        vm.prank(emergency);
        vm.expectRevert(abi.encodeWithSelector(OriginAssignment.EmergencySuspensionUsed.selector, NS));
        oa.suspendNamespace(NS, NOTICE);

        vm.prank(admin);
        oa.liftSuspension(NS);
        vm.prank(emergency);
        vm.expectRevert(abi.encodeWithSelector(OriginAssignment.EmergencySuspensionUsed.selector, NS));
        oa.suspendNamespace(NS, NOTICE);

        vm.warp(block.timestamp + 30 days);
        vm.prank(emergency);
        vm.expectRevert(abi.encodeWithSelector(OriginAssignment.EmergencySuspensionUsed.selector, NS));
        oa.suspendNamespace(NS, NOTICE);
    }

    function test_suspend_requiresNoticeDigest() public {
        _grantEmergency();
        vm.prank(emergency);
        vm.expectRevert(OriginAssignment.ZeroNoticeDigest.selector);
        oa.suspendNamespace(NS, bytes32(0));
    }

    /// Only the emergency role suspends. Governance does not hold it.
    function test_suspend_onlyEmergencyRole() public {
        vm.prank(admin);
        vm.expectRevert(
            abi.encodeWithSelector(IAccessControl.AccessControlUnauthorizedAccount.selector, admin, EMERGENCY_ROLE)
        );
        oa.suspendNamespace(NS, NOTICE);
    }

    /// Governance lifts a live suspension and the seats count again at once.
    function test_lift_restoresSeats() public {
        _vetAndSeatBoth();
        _grantEmergency();
        _suspend(NS);

        vm.expectEmit(true, true, true, true, address(oa));
        emit OriginAssignment.NamespaceSuspensionLifted(NS, admin);
        vm.prank(admin);
        oa.liftSuspension(NS);

        assertFalse(oa.isSuspended(NS));
        assertEq(oa.getOrigins(NS).length, 2);
    }

    function test_lift_revertsWhenNotSuspended() public {
        vm.prank(admin);
        vm.expectRevert(abi.encodeWithSelector(OriginAssignment.NotSuspended.selector, NS));
        oa.liftSuspension(NS);

        _grantEmergency();
        _suspend(NS);
        vm.warp(block.timestamp + 14 days);
        vm.prank(admin);
        vm.expectRevert(abi.encodeWithSelector(OriginAssignment.NotSuspended.selector, NS));
        oa.liftSuspension(NS);
    }

    /// The emergency authority lifts its own suspension, and the lift does not
    /// give it a second use on that namespace.
    function test_lift_byEmergencyKeepsTheUseSpent() public {
        _vetAndSeatBoth();
        _grantEmergency();
        _suspend(NS);

        vm.expectEmit(true, true, true, true, address(oa));
        emit OriginAssignment.NamespaceSuspensionLifted(NS, emergency);
        vm.prank(emergency);
        oa.liftSuspension(NS);

        assertEq(oa.getOrigins(NS).length, 2);
        assertTrue(oa.emergencySuspensionUsed(NS));
        vm.prank(emergency);
        vm.expectRevert(abi.encodeWithSelector(OriginAssignment.EmergencySuspensionUsed.selector, NS));
        oa.suspendNamespace(NS, NOTICE);
    }

    function test_lift_revertsForOtherCallers() public {
        _grantEmergency();
        _suspend(NS);
        vm.prank(stranger);
        vm.expectRevert(abi.encodeWithSelector(OriginAssignment.NotFoundationOrEmergency.selector, stranger));
        oa.liftSuspension(NS);
        vm.prank(publisher);
        vm.expectRevert(abi.encodeWithSelector(OriginAssignment.NotFoundationOrEmergency.selector, publisher));
        oa.liftSuspension(NS);
    }

    /// The foundation assigns and rotates the emergency authority.
    function test_emergencyRole_isFoundationAdministered() public view {
        assertEq(oa.getRoleAdmin(EMERGENCY_ROLE), FOUNDATION_ROLE);
    }

    function test_emergencyRole_governanceCannotGrant() public {
        vm.prank(gov);
        vm.expectRevert(
            abi.encodeWithSelector(IAccessControl.AccessControlUnauthorizedAccount.selector, gov, FOUNDATION_ROLE)
        );
        oa.grantRole(EMERGENCY_ROLE, emergency);
    }

    function test_suspensionEventTopics_frozen() public pure {
        assertEq(
            OriginAssignment.NamespaceSuspended.selector,
            keccak256("NamespaceSuspended(uint256,uint64,bytes32,address)"),
            "NamespaceSuspended"
        );
        assertEq(
            OriginAssignment.NamespaceSuspensionLifted.selector,
            keccak256("NamespaceSuspensionLifted(uint256,address)"),
            "NamespaceSuspensionLifted"
        );
    }

    function test_renounceRole_governanceRoleReverts() public {
        vm.prank(admin);
        vm.expectRevert(GovernedAccessControl.GovernanceRoleNotRenounceable.selector);
        oa.renounceRole(GOVERNANCE_ROLE, admin);
        assertTrue(oa.hasRole(GOVERNANCE_ROLE, admin), "admin keeps governance");
    }
}
