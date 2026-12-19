// SPDX-License-Identifier: MIT
pragma solidity 0.8.28;

import { Test } from "forge-std/Test.sol";
import { IGovernor } from "@openzeppelin/contracts/governance/IGovernor.sol";
import { TimelockController } from "@openzeppelin/contracts/governance/TimelockController.sol";

import { DecdnGovernor } from "../src/DecdnGovernor.sol";
import { IOperatorRegistry } from "../src/interfaces/IOperatorRegistry.sol";

import { MockOperatorRegistry } from "./mocks/MockOperatorRegistry.sol";
import { ProposalDescription } from "./utils/ProposalDescription.sol";

/// @notice #3115: a `voteCapBps` cut lowers every capped vote but not the
///         quorum. At the 1% floor, ten equal operators voting for together
///         cast about 9% of the network capacity, short of the 20% sensitive
///         quorum. The cut is therefore sensitive, so an ordinary majority
///         cannot make it and lock sensitive proposals out.
contract DecdnGovernorQuorumReachTest is Test {
    MockOperatorRegistry internal registry;
    TimelockController internal timelock;
    DecdnGovernor internal gov;

    uint64 internal constant EPOCH = 7 days;
    uint256 internal constant T = 200 * uint256(EPOCH) + 1;
    uint8 internal constant AGAINST = 0;
    uint8 internal constant FOR = 1;

    address[] internal ops;

    function setUp() public {
        registry = new MockOperatorRegistry(EPOCH);
        address[] memory empty = new address[](0);
        address[] memory exec = new address[](1);
        timelock = new TimelockController(48 hours, empty, exec, address(this));
        gov = new DecdnGovernor(IOperatorRegistry(address(registry)), timelock);
        timelock.grantRole(timelock.PROPOSER_ROLE(), address(gov));
        for (uint256 i = 0; i < 10; ++i) {
            address v = address(uint160(0x10000 + i));
            registry.setParticipatingSince(v, 1);
            registry.set(v, true, 1000);
            ops.push(v);
        }
        registry.setTotalMbps(10_000);
        vm.warp(T);
    }

    /// @dev Propose a cut to the 1% floor; the first `forCount` operators
    ///      vote for and the rest against.
    function _cutToFloor(uint256 forCount) internal returns (uint256 id) {
        address[] memory targets = new address[](1);
        targets[0] = address(gov);
        uint256[] memory values = new uint256[](1);
        bytes[] memory calldatas = new bytes[](1);
        calldatas[0] = abi.encodeCall(DecdnGovernor.setVoteCapBps, (100));
        vm.prank(ops[0]);
        id = gov.propose(
            targets, values, calldatas, ProposalDescription.withProposer("cut the vote cap to its floor", ops[0])
        );
        vm.warp(gov.proposalSnapshot(id) + 1);
        for (uint256 i = 0; i < ops.length; ++i) {
            vm.prank(ops[i]);
            gov.castVote(id, i < forCount ? FOR : AGAINST);
        }
        vm.warp(gov.proposalDeadline(id) + 1);
    }

    /// A 6-4 majority passes an ordinary proposal but not the cap cut.
    function test_capCut_simpleMajorityIsDefeated() public {
        uint256 id = _cutToFloor(6);
        assertTrue(gov.isSensitive(id));
        assertEq(uint256(gov.state(id)), uint256(IGovernor.ProposalState.Defeated));
        assertEq(gov.voteCapBps(), 1000);
    }

    /// Two thirds of the votes cast still cut the cap.
    function test_capCut_twoThirdsSucceeds() public {
        uint256 id = _cutToFloor(7);
        assertEq(uint256(gov.state(id)), uint256(IGovernor.ProposalState.Succeeded));
    }
}
