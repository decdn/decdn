// SPDX-License-Identifier: MIT
pragma solidity 0.8.28;

import { Vm } from "forge-std/Vm.sol";

import { OperatorRegistry } from "../src/OperatorRegistry.sol";

import { OperatorRegistryFixture } from "./OperatorRegistry.t.sol";

/// @title OperatorRegistry network capacity tests
/// @notice `totalDeclaredMbpsAtEpoch` sums `max(declaredMbps, floor)` over the
///         operators that hold a run, keyed by the epoch a change takes
///         effect. A lapse leaves the sum when someone settles it, and the
///         permissionless `poke` settles.
/// @dev    The rate is 1 TOKEN per Mbps per epoch, so a seat of `d` Mbps burns
///         `d` TOKEN an epoch.
contract OperatorRegistryCapacityTest is OperatorRegistryFixture {
    uint256 internal constant NEW_PK = 0xBEEF;

    function _total(uint64 epoch) internal view returns (uint256) {
        return registry.totalDeclaredMbpsAtEpoch(epoch);
    }

    function _accept(address from_, address to_) internal view returns (bytes memory) {
        (uint8 v, bytes32 r, bytes32 s) = vm.sign(NEW_PK, registry.migrationDigest(from_, to_));
        return abi.encodePacked(r, s, v);
    }

    function _setMin(uint256 newMin) internal {
        vm.prank(admin);
        registry.setMinDeclaredMbps(newMin);
    }

    // -----------------------------------------------------------------
    // Join
    // -----------------------------------------------------------------

    function test_join_addsCapacityFromNextEpoch() public {
        assertEq(_total(e0 + 1), 0, "empty network");
        _onboard("a", 200, 1000e18);
        assertEq(_total(e0), 0, "no capacity in the join epoch");
        assertEq(_total(e0 + 1), 200, "capacity from the next epoch");
        assertEq(_total(e0 + 50), 200, "capacity persists");
    }

    function test_join_byFundAddsCapacity() public {
        address op = _newOp("a");
        _declare(op, 300);
        _register(op);
        assertEq(_total(e0 + 1), 0, "no deposit, no run");
        _fund(op, 1000e18);
        assertEq(_total(e0), 0);
        assertEq(_total(e0 + 1), 300);
    }

    function test_join_fundByThirdPartyAddsNothing() public {
        address op = _newOp("a");
        address other = _newOp("other");
        _declare(op, 300);
        _register(op);
        vm.prank(other);
        registry.fund(op, 1000e18);
        assertEq(_total(e0 + 1), 0, "only the operator starts its run");
    }

    function test_join_originWithoutDepositAddsNothing() public {
        _onboard("origin", 0, 0);
        assertEq(_total(e0 + 1), 0);
    }

    function test_join_floorAppliesWhenDeclaredBelowIt() public {
        _onboard("a", 40, 1000e18);
        assertEq(_total(e0 + 1), 100, "a declaration below the floor counts as the floor");
    }

    // -----------------------------------------------------------------
    // declareMbps
    // -----------------------------------------------------------------

    function test_declare_duringRunMovesTotalFromNextEpoch() public {
        address op = _onboard("a", 200, 1000e18);
        _warpEpochs(2);
        uint64 cur = _ep();
        _declare(op, 400);
        assertEq(_total(cur), 200, "current epoch unchanged");
        assertEq(_total(cur + 1), 400, "new capacity from the next epoch");

        _declare(op, 150);
        assertEq(_total(cur), 200);
        assertEq(_total(cur + 1), 150, "a second declaration in the epoch overwrites the key");
    }

    function test_declare_withoutRunDoesNotChangeTotal() public {
        address op = _onboard("origin", 0, 0);
        _declare(op, 300);
        assertEq(_total(e0), 0);
        assertEq(_total(e0 + 1), 0);
        assertEq(_total(e0 + 5), 0);
    }

    function test_declare_afterLapseDoesNotChangeTotal() public {
        address op = _onboard("a", 100, 350e18);
        _warpEpochs(10);
        uint64 cur = _ep();
        _declare(op, 500);
        assertEq(_total(cur), 100, "the lapse leaves from the next epoch");
        assertEq(_total(cur + 1), 0, "the declaration after the lapse adds nothing");
    }

    // -----------------------------------------------------------------
    // Floor
    // -----------------------------------------------------------------

    function test_floor_loweringDeclarationMovesTotalByEffectiveMbps() public {
        _setMin(500);
        address op = _onboard("a", 100, 5000e18);
        assertEq(_total(e0 + 1), 500, "the floor binds at join");

        _warpEpochs(1);
        uint64 cur = _ep();
        _setMin(200);
        _declare(op, 100);
        assertEq(_total(cur), 500, "current epoch unchanged");
        assertEq(_total(cur + 1), 200, "the run floor drops to the live minimum");
    }

    function test_floor_raisedMinimumDoesNotChangeRunningOperator() public {
        address op = _onboard("a", 100, 5000e18);
        _setMin(800);
        _declare(op, 100);
        assertEq(_total(_ep() + 1), 100, "a raise applies to new runs only");
    }

    function test_floor_declarationAboveFloorCountsDeclaration() public {
        _setMin(500);
        address op = _onboard("a", 100, 10_000e18);
        _warpEpochs(1);
        _declare(op, 700);
        assertEq(_total(_ep() + 1), 700);
    }

    // -----------------------------------------------------------------
    // Leave and rejoin
    // -----------------------------------------------------------------

    function test_deregister_removesCapacityFromNextEpoch() public {
        address op = _onboard("a", 200, 1000e18);
        _warpEpochs(2);
        uint64 cur = _ep();
        vm.prank(op);
        registry.deregisterNode();
        assertEq(_total(cur), 200, "current epoch unchanged");
        assertEq(_total(cur + 1), 0, "gone from the next epoch");
    }

    function test_deregister_thenRegisterAddsCapacityBack() public {
        address op = _onboard("a", 200, 1000e18);
        _warpEpochs(2);
        uint64 cur = _ep();
        vm.prank(op);
        registry.deregisterNode();
        _warpEpochs(1);
        _register(op);
        assertEq(_total(cur + 1), 0);
        assertEq(_total(cur + 2), 200, "back from the epoch after the register");
    }

    function test_deregister_withoutRunChangesNothing() public {
        address op = _onboard("origin", 0, 0);
        vm.prank(op);
        registry.deregisterNode();
        assertEq(_total(e0 + 1), 0);
    }

    function test_reclaimNodeId_removesHolderCapacity() public {
        address op = _onboard("a", 200, 1000e18);
        address taker = _newOp("taker");
        _warpEpochs(1);
        uint64 cur = _ep();
        vm.prank(taker);
        registry.reclaimNodeId(_nodeId(op), hex"01");
        assertEq(_total(cur), 200);
        assertEq(_total(cur + 1), 0);
    }

    function test_rejoin_afterLapseAddsCapacityBack() public {
        address op = _onboard("a", 100, 350e18);
        _warpEpochs(10);
        uint64 cur = _ep();
        registry.poke(op);
        assertEq(_total(cur + 1), 0);

        address other = _newOp("other");
        vm.prank(other);
        registry.fund(op, 1000e18);
        assertEq(_total(cur + 1), 0, "a third-party fund starts no run");

        vm.prank(op);
        registry.rejoin();
        assertEq(_total(cur + 1), 100, "the rejoin adds the seat back");
    }

    // -----------------------------------------------------------------
    // Lapse and poke
    // -----------------------------------------------------------------

    function test_lapse_staysCountedUntilPoked() public {
        // 350 TOKEN at 100 TOKEN an epoch pays e0+1..e0+3 and lapses at e0+4.
        address op = _onboard("a", 100, 350e18);
        assertEq(_total(e0 + 1), 100);

        _warpEpochs(10);
        uint64 cur = _ep();
        assertFalse(registry.isParticipating(op, cur), "lapsed");
        assertEq(_total(cur), 100, "a lapse not yet settled stays counted");
        assertEq(_total(cur + 1), 100);

        address third = makeAddr("third");
        vm.expectEmit(true, false, false, true, address(registry));
        emit OperatorRegistry.Lapsed(op, e0 + 4);
        vm.expectEmit(true, false, false, true, address(registry));
        emit OperatorRegistry.Charged(op, 300e18, e0 + 3);
        vm.prank(third);
        registry.poke(op);

        assertEq(_total(cur), 100, "the current epoch is unchanged");
        assertEq(_total(cur + 1), 0, "the lapse leaves from the next epoch");
        for (uint64 e = e0 + 1; e <= cur; e++) {
            assertEq(_total(e), 100, "past epochs keep their value");
        }
        assertEq(_total(e0), 0);
    }

    function test_poke_secondPokeDoesNotRemoveTwice() public {
        address a = _onboard("a", 100, 350e18);
        address b = _onboard("b", 200, 10_000e18);
        _warpEpochs(10);
        uint64 cur = _ep();
        registry.poke(a);
        registry.poke(a);
        assertEq(_total(cur + 1), 200, "only a's seat leaves");
        assertTrue(registry.isParticipating(b, cur));
    }

    function test_pokeBatch_lapsesSeveralAndMatchesSingles() public {
        address a = _onboard("a", 100, 350e18);
        address b = _onboard("b", 150, 500e18);
        address c = _onboard("c", 200, 10_000e18);
        _warpEpochs(10);
        uint64 cur = _ep();
        assertEq(_total(cur + 1), 450, "lapses stay counted until poked");

        address[] memory ops = new address[](3);
        ops[0] = a;
        ops[1] = b;
        ops[2] = c;
        vm.prank(makeAddr("anyone"));
        registry.poke(ops);

        assertEq(_total(cur + 1), 200, "a and b leave, c stays");
        assertTrue(registry.isParticipating(c, cur));
        assertFalse(registry.isParticipating(a, cur));
        assertFalse(registry.isParticipating(b, cur));

        // A second batch over the same operators changes nothing.
        registry.poke(ops);
        assertEq(_total(cur + 1), 200);
    }

    function test_pokeBatch_skipsUnknownAndEmptyIsNoop() public {
        address origin = _onboard("origin", 0, 0);
        address stranger = makeAddr("stranger");
        _warpEpochs(3);
        uint256 supply = token.totalSupply();
        uint256 totalBefore = _total(_ep() + 1);

        address[] memory none = new address[](0);
        vm.recordLogs();
        registry.poke(none);
        address[] memory ops = new address[](2);
        ops[0] = stranger;
        ops[1] = origin;
        registry.poke(ops);
        Vm.Log[] memory logs = vm.getRecordedLogs();

        assertEq(logs.length, 0, "no events");
        assertEq(token.totalSupply(), supply, "no burn");
        assertEq(_total(_ep() + 1), totalBefore, "total untouched");
    }

    function test_pokeBatch_burnsAggregateOnce() public {
        address a = _onboard("a", 100, 350e18);
        address b = _onboard("b", 100, 350e18);
        _warpEpochs(10);
        uint256 supply = token.totalSupply();
        address[] memory ops = new address[](2);
        ops[0] = a;
        ops[1] = b;
        registry.poke(ops);
        assertEq(supply - token.totalSupply(), 600e18, "each operator pays its 300 TOKEN of unpaid epochs");
        assertEq(_deposit(a), 50e18);
        assertEq(_deposit(b), 50e18);
    }

    function test_poke_noRunIsNoop() public {
        address origin = _onboard("origin", 0, 0);
        address stranger = makeAddr("stranger");
        _fund(origin, 1);
        uint256 supply = token.totalSupply();
        uint256 dep = _deposit(origin);
        uint256 totalBefore = _total(e0 + 1);
        _warpEpochs(3);

        vm.recordLogs();
        registry.poke(origin);
        registry.poke(stranger);
        Vm.Log[] memory logs = vm.getRecordedLogs();

        assertEq(logs.length, 0, "no events");
        assertEq(token.totalSupply(), supply, "no burn");
        assertEq(_deposit(origin), dep, "deposit untouched");
        assertEq(_total(_ep() + 1), totalBefore, "total untouched");
    }

    function test_poke_burnsDueChargeOfLiveOperator() public {
        address op = _onboard("a", 100, 1000e18);
        _warpEpochs(2);
        uint256 supply = token.totalSupply();
        uint256 dep = _deposit(op);

        vm.expectEmit(true, false, false, true, address(registry));
        emit OperatorRegistry.Charged(op, 200e18, e0 + 2);
        registry.poke(op);

        assertEq(supply - token.totalSupply(), 200e18, "the due charge burns");
        assertEq(dep - _deposit(op), 200e18, "the deposit pays it");
        assertEq(_total(_ep() + 1), 100, "a live operator stays counted");
        assertTrue(registry.isParticipating(op, _ep()));
    }

    function test_poke_burnsChargeOfLapsedOperator() public {
        address op = _onboard("a", 100, 350e18);
        _warpEpochs(10);
        uint256 supply = token.totalSupply();
        registry.poke(op);
        assertEq(supply - token.totalSupply(), 300e18, "charges through the last paid epoch");
        assertEq(_deposit(op), 50e18);
    }

    function test_poke_worksWhilePaused() public {
        address op = _onboard("a", 100, 350e18);
        _warpEpochs(10);
        uint64 cur = _ep();
        vm.prank(admin);
        registry.pause();
        registry.poke(op);
        assertEq(_total(cur + 1), 0);
    }

    // -----------------------------------------------------------------
    // Migrate
    // -----------------------------------------------------------------

    function test_migrate_keepsTotalUnchanged() public {
        address from = _onboard("from", 250, 5000e18);
        address to = vm.addr(NEW_PK);
        _warpEpochs(2);
        uint64 cur = _ep();
        bytes memory sig = _accept(from, to);
        vm.prank(from);
        registry.migrate(to, sig);

        assertEq(_total(cur), 250);
        assertEq(_total(cur + 1), 250);
        assertEq(_total(cur + 5), 250);

        _warpEpochs(1);
        _declare(to, 400);
        assertEq(_total(_ep() + 1), 400, "the new address owns the seat");
    }

    function test_migrate_lapsedRunLeavesOnce() public {
        address from = _onboard("from", 100, 350e18);
        address to = vm.addr(NEW_PK);
        _warpEpochs(10);
        uint64 cur = _ep();
        bytes memory sig = _accept(from, to);
        vm.prank(from);
        registry.migrate(to, sig);
        assertEq(_total(cur), 100);
        assertEq(_total(cur + 1), 0, "the settle in migrate removes the lapsed seat");
        registry.poke(to);
        assertEq(_total(cur + 1), 0);
    }

    function test_migrate_thenLapseOfNewAddressLeaves() public {
        address from = _onboard("from", 100, 700e18);
        address to = vm.addr(NEW_PK);
        _warpEpochs(2);
        bytes memory sig = _accept(from, to);
        vm.prank(from);
        registry.migrate(to, sig);
        _warpEpochs(20);
        uint64 cur = _ep();
        assertEq(_total(cur + 1), 100);
        registry.poke(to);
        assertEq(_total(cur + 1), 0);
    }

    // -----------------------------------------------------------------
    // Sums and overwrites
    // -----------------------------------------------------------------

    function test_sum_overSeveralOperatorsAndSameEpochOverwrites() public {
        address a = _onboard("a", 100, 10_000e18);
        address b = _onboard("b", 200, 10_000e18);
        assertEq(_total(e0), 0);
        assertEq(_total(e0 + 1), 300, "two joins in one epoch share a key");

        _warpEpochs(1);
        _onboard("c", 300, 10_000e18);
        assertEq(_total(e0 + 1), 300);
        assertEq(_total(e0 + 2), 600);

        _declare(a, 500);
        _declare(b, 150);
        assertEq(_total(e0 + 1), 300);
        assertEq(_total(e0 + 2), 950, "two declarations in one epoch overwrite one key");

        _warpEpochs(1);
        vm.prank(a);
        registry.deregisterNode();
        assertEq(_total(e0 + 2), 950);
        assertEq(_total(e0 + 3), 450);
    }

    function test_sum_staleLapsedOperatorInflatesUntilPoked() public {
        address a = _onboard("a", 100, 350e18);
        address b = _onboard("b", 200, 10_000e18);
        _warpEpochs(10);
        uint64 cur = _ep();
        uint256 participating = registry.declaredMbpsAtEpoch(a, cur) * (registry.isParticipating(a, cur) ? 1 : 0)
            + registry.declaredMbpsAtEpoch(b, cur) * (registry.isParticipating(b, cur) ? 1 : 0);
        assertEq(participating, 200);
        assertEq(_total(cur), 300, "the sum is at least the participating capacity");
        registry.poke(a);
        assertEq(_total(cur + 1), participating);
    }

    // -----------------------------------------------------------------
    // Immutability of past epochs
    // -----------------------------------------------------------------

    function test_pastEpochReadsNeverChange() public {
        address a = _onboard("a", 100, 5000e18);
        _warpEpochs(1);
        address b = _onboard("b", 200, 5000e18);
        _warpEpochs(2);
        uint64 cur = _ep();

        uint256[] memory snap = new uint256[](cur + 1 - e0);
        for (uint64 e = e0; e <= cur; e++) {
            snap[e - e0] = _total(e);
        }

        _declare(a, 900);
        vm.prank(b);
        registry.deregisterNode();
        _onboard("c", 400, 5000e18);
        _warpEpochs(3);
        registry.poke(a);
        _declare(a, 50);

        for (uint64 e = e0; e <= cur; e++) {
            assertEq(_total(e), snap[e - e0], "past read is stable");
        }
    }
}
