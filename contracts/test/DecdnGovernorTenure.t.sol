// SPDX-License-Identifier: MIT
pragma solidity 0.8.28;

import { IGovernor } from "@openzeppelin/contracts/governance/IGovernor.sol";
import { TimelockController } from "@openzeppelin/contracts/governance/TimelockController.sol";

import { DeclaredMbpsHistoryLib } from "../src/DeclaredMbpsHistoryLib.sol";
import { OperatorRegistry } from "../src/OperatorRegistry.sol";

import { TestableDecdnGovernor } from "./DecdnGovernor.t.sol";
import { OperatorRegistryFixture } from "./OperatorRegistry.t.sol";
import { ProposalDescription } from "./utils/ProposalDescription.sol";

/// @title DecdnGovernor tenure over the real registry
/// @notice Capacity ramps over the time the operator paid for it, so capacity
///         added to an old run votes like the capacity of a new operator
///         (ADR 036 § Formula).
contract DecdnGovernorTenureTest is OperatorRegistryFixture {
    uint8 internal constant AGAINST = 0;
    uint8 internal constant FOR = 1;
    uint256 internal constant BITS_PER_MBIT = 1_000_000;
    uint256 internal constant DEPOSIT = 200_000e18;
    /// @dev The share cap against the ten honest operators at 10%: a ninth of
    ///      their 10,000 Mbps.
    uint256 internal constant HONEST_CAP = uint256(10_000 * BITS_PER_MBIT) / 9;

    TestableDecdnGovernor internal gov;
    address[] internal honest;

    function setUp() public override {
        super.setUp();
        address[] memory none = new address[](0);
        TimelockController timelock = new TimelockController(48 hours, none, none, address(this));
        gov = new TestableDecdnGovernor(registry, timelock);
        timelock.grantRole(timelock.PROPOSER_ROLE(), address(gov));
        for (uint256 i = 0; i < 10; ++i) {
            honest.push(_onboard(string.concat("honest", vm.toString(i)), 1000, DEPOSIT));
        }
    }

    /// @notice An operator aged at the floor and a new operator start to pay
    ///         for 1,000 Mbps in the same epoch. The 900 Mbps the aged one
    ///         adds ramps at the new operator's pace, up to the full weight.
    function test_raisedCapacityRampsLikeNewCapacity() public {
        address aged = _onboard("aged", 0, DEPOSIT); // the 100 Mbps floor
        _warpEpochs(28); // past the 6-month ramp

        _declare(aged, 1000);
        address fresh = _onboard("fresh", 1000, DEPOSIT);
        _warpEpochs(2);

        for (uint256 i = 0; i < 27; ++i) {
            uint256 t = block.timestamp - 1;
            uint256 raised = gov.getVotes(aged, t) - 100 * BITS_PER_MBIT; // less the 100 Mbps it aged
            assertApproxEqAbs(raised, gov.getVotes(fresh, t) * 9 / 10, 1, "raised capacity ramps at its own pace");
            _warpEpochs(1);
        }
        uint256 end = block.timestamp - 1;
        assertEq(gov.getVotes(aged, end), 1000 * BITS_PER_MBIT, "the raise reaches full weight");
        assertEq(gov.getVotes(fresh, end), 1000 * BITS_PER_MBIT, "the new operator reaches full weight");
    }

    /// @notice Twelve addresses age at the floor, raise to 3,000 Mbps for one
    ///         epoch and vote a fee-recipient change against ten honest
    ///         operators that all vote against it. The vote fails.
    function test_oneEpochRaiseDoesNotPassASensitiveProposal() public {
        address[] memory attackers = new address[](12);
        for (uint256 i = 0; i < attackers.length; ++i) {
            attackers[i] = _onboard(string.concat("attacker", vm.toString(i)), 0, DEPOSIT);
        }
        _warpEpochs(28);

        for (uint256 i = 0; i < attackers.length; ++i) {
            _declare(attackers[i], 3000);
        }
        _warpEpochs(1);
        // The raise is paid for this epoch; the cut lands in the next one.
        for (uint256 i = 0; i < attackers.length; ++i) {
            _declare(attackers[i], 0);
        }
        // Propose so that the snapshot, one day on, opens the next epoch.
        vm.warp((uint256(_ep()) + 1) * EPOCH - 1 days + 1);
        address[] memory targets = new address[](1);
        targets[0] = makeAddr("feeRouter");
        bytes[] memory calldatas = new bytes[](1);
        calldatas[0] = abi.encodeWithSignature("setFeeRecipient(address)", attackers[0]);
        vm.prank(attackers[0]);
        uint256 id = gov.propose(
            targets, new uint256[](1), calldatas, ProposalDescription.withProposer("take the fees", attackers[0])
        );
        assertTrue(gov.isSensitive(id));
        uint256 snapshot = gov.proposalSnapshot(id);
        assertEq(
            registry.declaredMbpsAtEpoch(attackers[0], uint64(snapshot / EPOCH) - 1),
            3000,
            "the snapshot reads the raise"
        );

        vm.warp(snapshot + 1);
        for (uint256 i = 0; i < attackers.length; ++i) {
            vm.prank(attackers[i]);
            gov.castVote(id, FOR);
        }
        for (uint256 i = 0; i < honest.length; ++i) {
            vm.prank(honest[i]);
            gov.castVote(id, AGAINST);
        }
        (uint256 againstVotes, uint256 forVotes,) = gov.proposalVotes(id);
        assertEq(againstVotes, 10_000 * BITS_PER_MBIT, "the honest operators vote at full weight");
        assertLt(forVotes, againstVotes / 2, "one epoch of capacity buys one epoch of ramp");

        vm.warp(gov.proposalDeadline(id) + 1);
        assertEq(uint256(gov.state(id)), uint256(IGovernor.ProposalState.Defeated));
    }

    /// @notice A lapse ends the run, so capacity paid for before it adds
    ///         nothing to the ramp of the next run.
    function test_capacityOfAnEarlierRunDoesNotCount() public {
        address op = _onboard("op", 1000, DEPOSIT);
        _warpEpochs(20);
        vm.prank(op);
        registry.withdraw(type(uint256).max, op);
        _warpEpochs(1);
        _fund(op, DEPOSIT);
        address fresh = _onboard("fresh", 1000, DEPOSIT);
        _warpEpochs(3);
        uint256 t = block.timestamp - 1;
        assertGt(gov.getVotes(fresh, t), 0, "setup: the new runs have weight");
        assertEq(gov.getVotes(op, t), gov.getVotes(fresh, t), "the earlier run adds nothing");
    }

    /// @notice The ramp is as long as `ageRampMonths` at the snapshot.
    function test_rampLengthFollowsAgeRampMonths() public {
        address op = _onboard("op", 1000, DEPOSIT);
        _warpEpochs(13);
        uint256 elapsed = block.timestamp - uint256(registry.participatingSince(op)) * EPOCH;
        uint208[4] memory months = [uint208(1), 3, 12, 24];
        for (uint256 i = 0; i < months.length; ++i) {
            gov.pushAgeRampMonthsForTest(months[i]);
            uint256 horizon = uint256(months[i]) * 30 days;
            uint256 counted = elapsed < horizon ? elapsed : horizon;
            assertEq(gov.getVotes(op, block.timestamp), 1000 * BITS_PER_MBIT * counted / horizon);
        }
    }

    /// @notice Capacity the operator changes after a snapshot leaves its
    ///         weight at that snapshot unchanged.
    function test_laterDeclarationsKeepThePastWeight() public {
        address op = _onboard("op", 1000, DEPOSIT);
        _warpEpochs(10);
        uint256 snapshot = block.timestamp;
        uint256 votes = gov.getVotes(op, snapshot);
        assertGt(votes, 0, "setup: the operator has weight");

        _declare(op, 100);
        _warpEpochs(2);
        assertEq(gov.getVotes(op, snapshot), votes, "a later cut");

        _declare(op, 3000);
        _warpEpochs(2);
        assertEq(gov.getVotes(op, snapshot), votes, "a later raise");
    }

    /// @notice A cut that takes effect in the snapshot's own epoch ends the
    ///         ramp of the dropped capacity at the start of that epoch.
    function test_cutInTheSnapshotEpochStopsTheRamp() public {
        address op = _onboard("op", 1000, DEPOSIT);
        _warpEpochs(28);
        _declare(op, 100);
        vm.warp((uint256(_ep()) + 1) * EPOCH + 3 days);
        uint256 expected = (1000 * BITS_PER_MBIT * 177 days + 100 * BITS_PER_MBIT * 3 days) / 180 days;
        assertEq(gov.getVotes(op, block.timestamp), expected);
    }

    /// @notice An address cannot declare capacity its deposit does not cover,
    ///         so it lifts another address's share cap by no more than the
    ///         floor it pays for.
    function test_unpaidSecondAddressDoesNotLiftTheCap() public {
        address big = _onboard("big", 10_000, 1_000_000e18);
        _warpEpochs(28);
        uint256 before = gov.getVotes(big, block.timestamp - 1);
        assertEq(before, HONEST_CAP, "setup: the share cap binds");

        address second = _onboard("second", 0, 100e18);
        vm.expectRevert(
            abi.encodeWithSelector(OperatorRegistry.InsufficientDeposit.selector, 100_000 * _liveRate(), 100e18)
        );
        vm.prank(second);
        registry.declareMbps(100_000);
        _warpEpochs(2);
        // The second address holds the 100 Mbps floor it pays for.
        assertLe(gov.getVotes(big, block.timestamp - 1), before + 100 * BITS_PER_MBIT / 9);
    }

    /// @notice A second address that pays for one epoch lifts the share cap in
    ///         the epochs that count its capacity, and in no other. With the
    ///         other capacity constant, the lift is gone once the second
    ///         address is out of the total.
    function test_paidSecondAddressLiftsTheCapOnlyInItsEpochs() public {
        address big = _onboard("big", 10_000, 1_000_000e18);
        _warpEpochs(28);
        assertEq(gov.getVotes(big, block.timestamp - 1), HONEST_CAP, "setup: the share cap binds");

        address second = _onboard("second", 100_000, 100_000e18);
        uint256 joined = uint256(_ep()) + 1;
        _warpEpochs(2);
        uint256 t = block.timestamp - 1;
        uint256 lifted = t - joined * EPOCH;
        assertEq(
            gov.getVotes(big, t),
            (HONEST_CAP * (180 days - lifted) + 10_000 * BITS_PER_MBIT * lifted) / 180 days,
            "the lift covers only the epochs that count the second address"
        );

        // It lapsed in this epoch, so a poke takes it out of the total from
        // the next one.
        registry.poke(second);
        _warpEpochs(2);
        assertEq(gov.getVotes(big, block.timestamp - 1), HONEST_CAP, "the lift ends with the capacity");
    }

    /// @notice However large the second address is, the lift is at most the
    ///         share of the ramp that its counted epochs cover.
    function test_largerSecondAddressLiftsNoFurther() public {
        address big = _onboard("big", 10_000, 1_000_000e18);
        _warpEpochs(28);
        uint256 snap = vm.snapshotState();
        _onboard("second", 100_000, 100_000e18);
        _warpEpochs(2);
        uint256 lifted = gov.getVotes(big, block.timestamp - 1);
        vm.revertToState(snap);
        _onboard("second", 900_000, 900_000e18);
        _warpEpochs(2);
        assertEq(gov.getVotes(big, block.timestamp - 1), lifted);
    }

    /// @notice A lapsed address stays in the total, and lifts the share cap,
    ///         in every epoch until someone pokes it.
    function test_lapsedAddressLiftsTheCapUntilPoked() public {
        address big = _onboard("big", 10_000, 1_000_000e18);
        _warpEpochs(28);
        address second = _onboard("second", 100_000, 100_000e18);
        uint256 joined = uint256(_ep()) + 1;
        _warpEpochs(2);
        assertFalse(registry.isActive(second), "setup: the second address lapsed");
        _warpEpochs(4);
        uint256 t = block.timestamp - 1;
        uint256 lifted = t - joined * EPOCH;
        assertEq(
            gov.getVotes(big, t),
            (HONEST_CAP * (180 days - lifted) + 10_000 * BITS_PER_MBIT * lifted) / 180 days,
            "an unpoked lapse lifts every epoch since the join"
        );

        registry.poke(second);
        _warpEpochs(2);
        assertEq(gov.getVotes(big, block.timestamp - 1), HONEST_CAP, "a poke ends the lift");
    }

    /// @notice A poke does not take lapsed capacity out of the epochs that
    ///         already counted it. When the other capacity grows later, those
    ///         epochs count up to the new share cap, not their own.
    function test_pokeLeavesTheLiftInPastEpochsWhenTheNetworkGrows() public {
        address big = _onboard("big", 10_000, 1_000_000e18);
        _warpEpochs(28);
        address second = _onboard("second", 100_000, 100_000e18);
        uint256 joined = uint256(_ep()) + 1;
        _warpEpochs(2);
        registry.poke(second);
        // The others hold 100,000 Mbps from the next epoch, the first without
        // the second address: the cap is above the capacity of `big`.
        _onboard("growth", 90_000, 900_000e18);
        _warpEpochs(2);
        uint256 t = block.timestamp - 1;
        uint256 full = t - joined * EPOCH;
        assertEq(
            gov.getVotes(big, t),
            (HONEST_CAP * (180 days - full) + 10_000 * BITS_PER_MBIT * full) / 180 days,
            "the epochs that held the second address stay lifted"
        );
    }

    /// @notice Capacity that has left the network does not hold a share cap
    ///         up: the cap at the last elapsed epoch bounds every epoch.
    function test_departedCapacityDoesNotHoldTheCapUp() public {
        address big = _onboard("big", 10_000, 1_000_000e18);
        _warpEpochs(28);
        for (uint256 i = 1; i < honest.length; ++i) {
            vm.prank(honest[i]);
            registry.withdraw(type(uint256).max, honest[i]);
        }
        _warpEpochs(2);
        // One honest operator is left: the cap is 1,000 / 9 Mbps.
        assertEq(gov.getVotes(big, block.timestamp - 1), uint256(1000 * BITS_PER_MBIT) / 9);
    }

    /// @notice An operator that was alone for the whole ramp gets no head
    ///         start over the nine that join later: the epochs in which no
    ///         other capacity stood against it count for nothing.
    function test_soleOperatorGetsNoHeadStart() public {
        for (uint256 i = 1; i < honest.length; ++i) {
            vm.prank(honest[i]);
            registry.withdraw(type(uint256).max, honest[i]);
        }
        address old = honest[0];
        _warpEpochs(28);
        assertEq(gov.getVotes(old, block.timestamp - 1), 0, "alone, the share cap is 0");

        address[9] memory fresh;
        for (uint256 i = 0; i < fresh.length; ++i) {
            fresh[i] = _onboard(string.concat("fresh", vm.toString(i)), 1000, DEPOSIT);
        }
        _warpEpochs(2);
        uint256 t = block.timestamp - 1;
        assertGt(gov.getVotes(old, t), 0, "setup: the operators have weight");
        for (uint256 i = 0; i < fresh.length; ++i) {
            assertEq(gov.getVotes(fresh[i], t), gov.getVotes(old, t), "equal capacity, equal weight");
        }
    }

    /// @notice The gas of one weight read at the launch ramp, with a
    ///         declaration in every epoch of the window.
    function test_gas_getVotes_6MonthRamp() public {
        _gasGetVotes(28, "getVotes_6months");
    }

    /// @notice The gas of one weight read at the longest ramp, 24 months, with
    ///         a declaration in every epoch of the window.
    function test_gas_getVotes_24MonthRamp() public {
        gov.pushAgeRampMonthsForTest(24);
        _gasGetVotes(105, "getVotes_24months");
    }

    /// @dev Every account the read touches is cold, as in a vote's own
    ///      transaction.
    function _gasGetVotes(uint256 epochs, string memory label) internal {
        address op = _onboard("busy", 1000, 900_000e18);
        for (uint256 i = 0; i < epochs; ++i) {
            _warpEpochs(1);
            _declare(op, 1000 + i % 2);
        }
        _warpEpochs(1);
        vm.cool(address(gov));
        vm.cool(address(registry));
        vm.cool(address(token));
        vm.cool(address(DeclaredMbpsHistoryLib));
        uint256 votes = gov.getVotes(op, block.timestamp - 1);
        vm.snapshotGasLastCall("DecdnGovernor", label);
        assertGe(votes, 1000 * BITS_PER_MBIT, "full ramp");
    }
}
