// SPDX-License-Identifier: MIT
pragma solidity 0.8.28;

import { IGovernor } from "@openzeppelin/contracts/governance/IGovernor.sol";
import { TimelockController } from "@openzeppelin/contracts/governance/TimelockController.sol";

import { DeclaredMbpsHistoryLib } from "../src/DeclaredMbpsHistoryLib.sol";

import { TestableDecdnGovernor } from "./DecdnGovernor.t.sol";
import { OperatorRegistryFixture } from "./OperatorRegistry.t.sol";

/// @title DecdnGovernor tenure over the real registry
/// @notice Capacity ramps over the time the operator paid for it, so capacity
///         added to an old run votes like the capacity of a new operator
///         (ADR 036 § Formula).
contract DecdnGovernorTenureTest is OperatorRegistryFixture {
    uint8 internal constant AGAINST = 0;
    uint8 internal constant FOR = 1;
    uint256 internal constant BITS_PER_MBIT = 1_000_000;
    uint256 internal constant DEPOSIT = 200_000e18;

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
        uint256 id = gov.propose(targets, new uint256[](1), calldatas, "take the fees");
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
