// SPDX-License-Identifier: MIT
pragma solidity 0.8.28;

import { Test } from "forge-std/Test.sol";
import { IGovernor } from "@openzeppelin/contracts/governance/IGovernor.sol";
import { IAccessControl } from "@openzeppelin/contracts/access/IAccessControl.sol";
import { TimelockController } from "@openzeppelin/contracts/governance/TimelockController.sol";

import { DecdnGovernor } from "../src/DecdnGovernor.sol";
import { IFeeRouter } from "../src/interfaces/IFeeRouter.sol";
import { IOperatorRegistry } from "../src/interfaces/IOperatorRegistry.sol";

import { MockFeeRouter } from "./mocks/MockFeeRouter.sol";
import { MockOperatorRegistry } from "./mocks/MockOperatorRegistry.sol";

/// @notice A governed target the Timelock calls: one sensitive setter and one
///         ordinary parameter.
contract SensitiveTarget {
    address public immutable governance;
    address public feeRecipient;
    uint256 public param;

    error NotGovernance();

    constructor(address governance_) {
        governance = governance_;
    }

    function setFeeRecipient(address newAddr) external {
        if (msg.sender != governance) revert NotGovernance();
        feeRecipient = newAddr;
    }

    function setParam(uint256 value) external {
        if (msg.sender != governance) revert NotGovernance();
        param = value;
    }
}

/// @title DecdnGovernor sensitive-proposal tests
/// @notice ADR 009 § Sensitive proposals: classification at `propose`, the
///         2/3 supermajority over for + against + abstain, the 20% votes-for
///         quorum, the 7-day Timelock floor, and the Timelock plumbing the
///         Governor owns (`relay` disabled, no timelock setter, cancellation
///         in the Timelock).
/// @dev    Vote weight is injected through mock `FeeRouter` +
///         `OperatorRegistry`. Every voter has a run from epoch 1 (full
///         ramp) and bytes only in epoch 199, the last fully-elapsed epoch at
///         every snapshot these tests take. The window total is fixed at
///         `TOTAL`, and no voter exceeds `TOTAL / 10`, so the share cap never
///         binds and each voter's weight equals its seeded bytes.
contract DecdnGovernorSensitiveTest is Test {
    MockFeeRouter internal feeRouter;
    MockOperatorRegistry internal registry;
    TimelockController internal timelock;
    DecdnGovernor internal gov;
    SensitiveTarget internal target;

    uint64 internal constant EPOCH = 7 days;
    uint64 internal constant WINDOW = 13;
    uint256 internal constant TIMELOCK_DELAY = 48 hours;

    /// @dev Proposals open inside epoch 200; the window ends at epoch 199.
    uint256 internal constant T = 200 * uint256(EPOCH) + 1;
    uint64 internal constant SEEDED_EPOCH = 199;

    uint256 internal constant TOTAL = 10_000_000;
    /// @dev 4% of `TOTAL`.
    uint256 internal constant ORDINARY_QUORUM = 400_000;
    /// @dev 20% of `TOTAL`.
    uint256 internal constant SENSITIVE_QUORUM = 2_000_000;
    /// @dev 0.1% of `TOTAL`.
    uint256 internal constant THRESHOLD = 10_000;

    uint8 internal constant AGAINST = 0;
    uint8 internal constant FOR = 1;
    uint8 internal constant ABSTAIN = 2;

    bytes32 internal constant VETTER_ROLE = keccak256("VETTER_ROLE");
    bytes32 internal constant SOME_ROLE = keccak256("PAUSER_ROLE");

    address internal proposer;
    address internal canceller = address(0xCA9CE1);
    address internal other = address(0x07E4);

    uint256 internal _voterCount;
    uint256 internal _propCounter;

    function setUp() public {
        feeRouter = new MockFeeRouter(WINDOW, EPOCH);
        registry = new MockOperatorRegistry(EPOCH);

        address[] memory empty = new address[](0);
        address[] memory exec = new address[](1);
        exec[0] = address(0);
        timelock = new TimelockController(TIMELOCK_DELAY, empty, exec, address(this));

        gov = new DecdnGovernor(IFeeRouter(address(feeRouter)), IOperatorRegistry(address(registry)), timelock);
        timelock.grantRole(timelock.PROPOSER_ROLE(), address(gov));
        timelock.grantRole(timelock.CANCELLER_ROLE(), canceller);

        target = new SensitiveTarget(address(timelock));

        feeRouter.setTotalBytes(SEEDED_EPOCH, TOTAL);
        vm.warp(T);
        proposer = _voter(THRESHOLD);
    }

    // -----------------------------------------------------------------
    // Helpers
    // -----------------------------------------------------------------

    /// @dev A fresh operator whose weight at every snapshot here is `weight`.
    function _voter(uint256 weight) internal returns (address v) {
        _voterCount++;
        v = address(uint160(0x10000 + _voterCount));
        registry.setParticipatingSince(v, 1);
        registry.setDeclaredMbpsAtEpoch(v, SEEDED_EPOCH, 1000);
        feeRouter.setBytes(v, SEEDED_EPOCH, weight);
    }

    function _args(address t, bytes memory data)
        internal
        pure
        returns (address[] memory targets, uint256[] memory values, bytes[] memory calldatas)
    {
        targets = new address[](1);
        targets[0] = t;
        values = new uint256[](1);
        calldatas = new bytes[](1);
        calldatas[0] = data;
    }

    function _desc() internal returns (string memory) {
        _propCounter++;
        return string(abi.encodePacked("sensitive test proposal #", vm.toString(_propCounter)));
    }

    struct Proposal {
        uint256 id;
        address[] targets;
        uint256[] values;
        bytes[] calldatas;
        bytes32 descHash;
    }

    function _proposeBatch(address[] memory targets, bytes[] memory calldatas) internal returns (Proposal memory p) {
        p.targets = targets;
        p.values = new uint256[](targets.length);
        p.calldatas = calldatas;
        string memory desc = _desc();
        p.descHash = keccak256(bytes(desc));
        vm.prank(proposer);
        p.id = gov.propose(p.targets, p.values, p.calldatas, desc);
    }

    function _propose(address t, bytes memory data) internal returns (Proposal memory p) {
        (address[] memory targets,, bytes[] memory calldatas) = _args(t, data);
        p = _proposeBatch(targets, calldatas);
    }

    function _isSensitive(address t, bytes memory data) internal returns (bool) {
        return gov.isSensitive(_propose(t, data).id);
    }

    /// @dev A sensitive proposal: `setFeeRecipient` on the target.
    function _proposeSensitive() internal returns (Proposal memory p) {
        p = _propose(address(target), abi.encodeCall(SensitiveTarget.setFeeRecipient, (other)));
        assertTrue(gov.isSensitive(p.id), "fixture not sensitive");
    }

    /// @dev An ordinary proposal: `setParam` on the target.
    function _proposeOrdinary() internal returns (Proposal memory p) {
        p = _propose(address(target), abi.encodeCall(SensitiveTarget.setParam, (7)));
        assertFalse(gov.isSensitive(p.id), "fixture sensitive");
    }

    function _activate(Proposal memory p) internal {
        vm.warp(gov.proposalSnapshot(p.id) + 1);
    }

    function _close(Proposal memory p) internal {
        vm.warp(gov.proposalDeadline(p.id) + 1);
    }

    function _vote(Proposal memory p, uint256 weight, uint8 support) internal {
        address v = _voter(weight);
        assertEq(gov.getVotes(v, gov.proposalSnapshot(p.id)), weight, "voter weight");
        vm.prank(v);
        gov.castVote(p.id, support);
    }

    function _assertState(Proposal memory p, IGovernor.ProposalState want) internal view {
        assertEq(uint256(gov.state(p.id)), uint256(want));
    }

    /// @dev Pass `p` with votes for of exactly the sensitive quorum.
    function _pass(Proposal memory p) internal {
        _activate(p);
        _vote(p, 1_000_000, FOR);
        _vote(p, 1_000_000, FOR);
        _close(p);
        _assertState(p, IGovernor.ProposalState.Succeeded);
    }

    function _queue(Proposal memory p) internal {
        gov.queue(p.targets, p.values, p.calldatas, p.descHash);
    }

    function _execute(Proposal memory p) internal {
        gov.execute(p.targets, p.values, p.calldatas, p.descHash);
    }

    function _opId(Proposal memory p) internal view returns (bytes32) {
        bytes32 salt = bytes32(bytes20(address(gov))) ^ p.descHash;
        return timelock.hashOperationBatch(p.targets, p.values, p.calldatas, 0, salt);
    }

    // =================================================================
    // Classification
    // =================================================================

    function test_classify_timelockTargetIsSensitive() public {
        assertTrue(_isSensitive(address(timelock), abi.encodeCall(TimelockController.updateDelay, (3 days))));
        assertTrue(_isSensitive(address(timelock), ""));
    }

    function test_classify_governorTargetIsSensitive() public {
        assertTrue(_isSensitive(address(gov), abi.encodeCall(DecdnGovernor.setAgeRampMonths, (12))));
        assertTrue(_isSensitive(address(gov), abi.encodeCall(DecdnGovernor.relay, (address(target), 0, ""))));
        assertTrue(_isSensitive(address(gov), ""));
    }

    function test_classify_governorSetVoteCapBpsIsOrdinary() public {
        assertFalse(_isSensitive(address(gov), abi.encodeCall(DecdnGovernor.setVoteCapBps, (500))));
    }

    /// @notice `setVoteCapBps` is ordinary only on the Governor itself.
    function test_classify_setVoteCapBpsElsewhereIsOrdinary() public {
        assertFalse(_isSensitive(address(target), abi.encodeCall(DecdnGovernor.setVoteCapBps, (500))));
    }

    function test_classify_setFeeRecipientOnAnyTargetIsSensitive() public {
        assertTrue(_isSensitive(address(target), abi.encodeCall(SensitiveTarget.setFeeRecipient, (other))));
        assertTrue(_isSensitive(address(0xBEEF), abi.encodeCall(SensitiveTarget.setFeeRecipient, (other))));
    }

    function test_classify_roleChangesOnAnyTargetAreSensitive() public {
        assertTrue(_isSensitive(address(target), abi.encodeCall(IAccessControl.grantRole, (SOME_ROLE, other))));
        assertTrue(_isSensitive(address(target), abi.encodeCall(IAccessControl.revokeRole, (SOME_ROLE, other))));
        assertTrue(_isSensitive(address(target), abi.encodeCall(IAccessControl.renounceRole, (SOME_ROLE, other))));
        // DEFAULT_ADMIN_ROLE is a role like any other.
        assertTrue(_isSensitive(address(0xBEEF), abi.encodeCall(IAccessControl.grantRole, (bytes32(0), other))));
    }

    function test_classify_vetterRoleChangesAreOrdinary() public {
        assertFalse(_isSensitive(address(target), abi.encodeCall(IAccessControl.grantRole, (VETTER_ROLE, other))));
        assertFalse(_isSensitive(address(target), abi.encodeCall(IAccessControl.revokeRole, (VETTER_ROLE, other))));
        assertFalse(_isSensitive(address(target), abi.encodeCall(IAccessControl.renounceRole, (VETTER_ROLE, other))));
    }

    function test_classify_regionalBodyChangesAreSensitive() public {
        bytes4 reg = bytes4(keccak256("registerRegionalBody(bytes32,address)"));
        bytes4 dereg = bytes4(keccak256("deregisterRegionalBody(bytes32)"));
        assertTrue(_isSensitive(address(target), abi.encodeWithSelector(reg, bytes32("DE"), other)));
        assertTrue(_isSensitive(address(target), abi.encodeWithSelector(dereg, bytes32("DE"))));
    }

    function test_classify_ordinaryParameterCallIsOrdinary() public {
        assertFalse(_isSensitive(address(target), abi.encodeCall(SensitiveTarget.setParam, (7))));
        assertFalse(_isSensitive(address(feeRouter), abi.encodeWithSignature("setDeliveryFloor(uint256)", 250)));
    }

    function test_classify_mixedBatchWithOneSensitiveCallIsSensitive() public {
        address[] memory targets = new address[](3);
        bytes[] memory calldatas = new bytes[](3);
        targets[0] = address(target);
        calldatas[0] = abi.encodeCall(SensitiveTarget.setParam, (1));
        targets[1] = address(target);
        calldatas[1] = abi.encodeCall(SensitiveTarget.setParam, (2));
        targets[2] = address(target);
        calldatas[2] = abi.encodeCall(SensitiveTarget.setFeeRecipient, (other));
        assertTrue(gov.isSensitive(_proposeBatch(targets, calldatas).id), "sensitive last");

        calldatas[0] = abi.encodeCall(IAccessControl.grantRole, (SOME_ROLE, other));
        calldatas[2] = abi.encodeCall(SensitiveTarget.setParam, (3));
        assertTrue(gov.isSensitive(_proposeBatch(targets, calldatas).id), "sensitive first");

        calldatas[0] = abi.encodeCall(SensitiveTarget.setParam, (4));
        assertFalse(gov.isSensitive(_proposeBatch(targets, calldatas).id), "all ordinary");
    }

    /// @notice Calldata shorter than a selector carries no selector; calldata
    ///         holding a role selector but no full role argument reads role 0,
    ///         which is not `VETTER_ROLE`.
    function test_classify_shortCalldata() public {
        bytes4 setFee = SensitiveTarget.setFeeRecipient.selector;
        // Three bytes of the `setFeeRecipient` selector: no selector, ordinary.
        assertFalse(_isSensitive(address(target), abi.encodePacked(bytes3(setFee))));
        // Empty calldata to an ordinary target: ordinary.
        assertFalse(_isSensitive(address(target), ""));
        // The bare selector is enough.
        assertTrue(_isSensitive(address(target), abi.encodePacked(setFee)));
        // `grantRole` with a truncated role argument: sensitive.
        assertTrue(_isSensitive(address(target), abi.encodePacked(IAccessControl.grantRole.selector)));
        assertTrue(
            _isSensitive(address(target), abi.encodePacked(IAccessControl.grantRole.selector, bytes31(VETTER_ROLE)))
        );
        // `grantRole(VETTER_ROLE)` with the role in full and no account: ordinary.
        assertFalse(_isSensitive(address(target), abi.encodePacked(IAccessControl.grantRole.selector, VETTER_ROLE)));
    }

    function test_propose_emitsSensitiveProposal() public {
        (address[] memory targets, uint256[] memory values, bytes[] memory calldatas) =
            _args(address(target), abi.encodeCall(SensitiveTarget.setFeeRecipient, (other)));
        string memory desc = _desc();
        uint256 id = gov.hashProposal(targets, values, calldatas, keccak256(bytes(desc)));
        vm.expectEmit(true, false, false, false, address(gov));
        emit DecdnGovernor.SensitiveProposal(id);
        vm.prank(proposer);
        gov.propose(targets, values, calldatas, desc);
    }

    // =================================================================
    // Counting: for ≥ 2/3 × (for + against + abstain)
    // =================================================================

    function test_count_exactlyTwoThirdsPasses() public {
        Proposal memory p = _proposeSensitive();
        _activate(p);
        _vote(p, 1_000_000, FOR);
        _vote(p, 1_000_000, FOR);
        _vote(p, 1_000_000, AGAINST);
        _close(p);
        _assertState(p, IGovernor.ProposalState.Succeeded);
    }

    function test_count_justBelowTwoThirdsFails() public {
        Proposal memory p = _proposeSensitive();
        _activate(p);
        _vote(p, 1_000_000, FOR);
        _vote(p, 1_000_000, FOR);
        _vote(p, 999_999, AGAINST);
        _vote(p, 2, AGAINST);
        _close(p);
        _assertState(p, IGovernor.ProposalState.Defeated);
    }

    /// @notice Abstain enters the denominator: exactly 2/3 with abstain passes.
    function test_count_abstainCountsInTheRatio_exact() public {
        Proposal memory p = _proposeSensitive();
        _activate(p);
        _vote(p, 1_000_000, FOR);
        _vote(p, 1_000_000, FOR);
        _vote(p, 1_000_000, ABSTAIN);
        _close(p);
        _assertState(p, IGovernor.ProposalState.Succeeded);
    }

    /// @notice Abstain counts against the ratio: the same votes pass an
    ///         ordinary proposal (for > against) and defeat a sensitive one.
    function test_count_abstainCountsAgainstTheRatio() public {
        Proposal memory s = _proposeSensitive();
        Proposal memory o = _proposeOrdinary();
        _activate(s);
        for (uint256 i = 0; i < 2; i++) {
            Proposal memory p = i == 0 ? s : o;
            _vote(p, 1_000_000, FOR);
            _vote(p, 1_000_000, FOR);
            _vote(p, 999_999, ABSTAIN);
            _vote(p, 2, ABSTAIN);
        }
        _close(s);
        _assertState(s, IGovernor.ProposalState.Defeated);
        _assertState(o, IGovernor.ProposalState.Succeeded);
    }

    /// @notice No votes at all defeats a sensitive proposal, even over an
    ///         empty window where the quorum is 0.
    function test_count_zeroVotesFails() public {
        Proposal memory p = _proposeSensitive();
        _close(p);
        _assertState(p, IGovernor.ProposalState.Defeated);

        // Epoch 500: the window (487..499) is empty, so the quorum and the
        // proposal threshold are 0.
        vm.warp(500 * uint256(EPOCH) + 1);
        Proposal memory empty = _proposeSensitive();
        assertEq(gov.quorum(gov.proposalSnapshot(empty.id)), 0);
        _close(empty);
        _assertState(empty, IGovernor.ProposalState.Defeated);
    }

    // =================================================================
    // Quorum
    // =================================================================

    function test_quorum_sensitiveNeedsTwentyPercentFor() public {
        Proposal memory p = _proposeSensitive();
        _activate(p);
        _vote(p, 1_000_000, FOR);
        _vote(p, 1_000_000, FOR);
        _close(p);
        _assertState(p, IGovernor.ProposalState.Succeeded);
    }

    /// @notice One vote short of 20% fails although the ratio holds; abstain
    ///         does not count toward the sensitive quorum.
    function test_quorum_sensitiveJustBelowFailsAndAbstainDoesNotCount() public {
        Proposal memory p = _proposeSensitive();
        _activate(p);
        _vote(p, 1_000_000, FOR);
        _vote(p, 999_999, FOR);
        // 1_999_999 × 3 ≥ 2 × 2_999_999: the 2/3 ratio holds.
        _vote(p, 1_000_000, ABSTAIN);
        _close(p);
        _assertState(p, IGovernor.ProposalState.Defeated);
    }

    /// @notice An ordinary proposal reaches its 4% quorum on for + abstain.
    function test_quorum_ordinaryCountsForAndAbstain() public {
        Proposal memory p = _proposeOrdinary();
        assertEq(gov.quorum(gov.proposalSnapshot(p.id)), ORDINARY_QUORUM);
        _activate(p);
        _vote(p, 100_000, FOR);
        _vote(p, 300_000, ABSTAIN);
        _close(p);
        _assertState(p, IGovernor.ProposalState.Succeeded);
    }

    function test_quorum_ordinaryJustBelowFails() public {
        Proposal memory p = _proposeOrdinary();
        _activate(p);
        _vote(p, 100_000, FOR);
        _vote(p, 299_999, ABSTAIN);
        _close(p);
        _assertState(p, IGovernor.ProposalState.Defeated);
    }

    /// @notice The votes that carry an ordinary proposal fall short of the
    ///         sensitive quorum.
    function test_quorum_ordinaryQuorumDoesNotCarrySensitive() public {
        Proposal memory p = _proposeSensitive();
        _activate(p);
        _vote(p, ORDINARY_QUORUM, FOR);
        _close(p);
        _assertState(p, IGovernor.ProposalState.Defeated);
        assertLt(ORDINARY_QUORUM, SENSITIVE_QUORUM);
    }

    // =================================================================
    // Queue
    // =================================================================

    function test_queue_sensitiveWaitsSevenDays_ordinaryTheMinDelay() public {
        Proposal memory s = _proposeSensitive();
        Proposal memory o = _proposeOrdinary();
        _activate(s);
        for (uint256 i = 0; i < 2; i++) {
            Proposal memory p = i == 0 ? s : o;
            _vote(p, 1_000_000, FOR);
            _vote(p, 1_000_000, FOR);
        }
        _close(s);

        uint256 queuedAt = block.timestamp;
        _queue(s);
        _queue(o);
        assertEq(gov.proposalEta(s.id), queuedAt + 7 days, "sensitive eta");
        assertEq(gov.proposalEta(o.id), queuedAt + TIMELOCK_DELAY, "ordinary eta");
        assertEq(timelock.getTimestamp(_opId(s)), queuedAt + 7 days, "sensitive timelock timestamp");
        assertEq(timelock.getTimestamp(_opId(o)), queuedAt + TIMELOCK_DELAY, "ordinary timelock timestamp");
        _assertState(s, IGovernor.ProposalState.Queued);

        // The ordinary proposal executes after the Timelock's minimum delay.
        vm.warp(queuedAt + TIMELOCK_DELAY);
        _execute(o);
        assertEq(target.param(), 7);

        // The sensitive one cannot execute until 7 days have passed.
        vm.warp(queuedAt + 7 days - 1);
        vm.expectRevert(
            abi.encodeWithSelector(
                TimelockController.TimelockUnexpectedOperationState.selector,
                _opId(s),
                bytes32(uint256(1) << uint8(TimelockController.OperationState.Ready))
            )
        );
        _execute(s);

        vm.warp(queuedAt + 7 days);
        _execute(s);
        assertEq(target.feeRecipient(), other);
    }

    /// @notice A Timelock whose minimum delay exceeds 7 days holds sensitive
    ///         proposals for that longer delay.
    function test_queue_sensitiveUsesLongerMinDelay() public {
        address[] memory empty = new address[](0);
        address[] memory exec = new address[](1);
        exec[0] = address(0);
        timelock = new TimelockController(10 days, empty, exec, address(this));
        gov = new DecdnGovernor(IFeeRouter(address(feeRouter)), IOperatorRegistry(address(registry)), timelock);
        timelock.grantRole(timelock.PROPOSER_ROLE(), address(gov));
        target = new SensitiveTarget(address(timelock));
        // The Governor's parameters are checkpointed from its deploy second.
        vm.warp(block.timestamp + 1);

        Proposal memory p = _proposeSensitive();
        _pass(p);
        uint256 queuedAt = block.timestamp;
        _queue(p);
        assertEq(gov.proposalEta(p.id), queuedAt + 10 days);
    }

    // =================================================================
    // Timelock plumbing
    // =================================================================

    function test_relay_revertsDirectly() public {
        vm.expectRevert(abi.encodeWithSelector(IGovernor.GovernorOnlyExecutor.selector, address(this)));
        gov.relay(address(target), 0, abi.encodeCall(SensitiveTarget.setParam, (1)));
    }

    function test_relay_revertsEvenThroughGovernance() public {
        Proposal memory p = _propose(
            address(gov),
            abi.encodeCall(
                DecdnGovernor.relay, (address(target), 0, abi.encodeCall(SensitiveTarget.setFeeRecipient, (other)))
            )
        );
        assertTrue(gov.isSensitive(p.id));
        _pass(p);
        _queue(p);
        vm.warp(gov.proposalEta(p.id));
        vm.expectRevert(DecdnGovernor.RelayDisabled.selector);
        _execute(p);
        assertEq(target.feeRecipient(), address(0));
    }

    /// @notice The Governor has no timelock setter: even the Timelock cannot
    ///         call `updateTimelock`.
    function test_updateTimelock_doesNotExist() public {
        bytes memory data = abi.encodeWithSignature("updateTimelock(address)", address(0xBAD));
        vm.prank(address(timelock));
        (bool ok,) = address(gov).call(data);
        assertFalse(ok, "updateTimelock succeeded");
        (ok,) = address(gov).call(data);
        assertFalse(ok, "updateTimelock succeeded");
        assertEq(gov.timelock(), address(timelock));
    }

    /// @notice A queued proposal cancelled in the Timelock by a
    ///         `CANCELLER_ROLE` holder reads Canceled and cannot execute.
    function test_timelockCancel_readsCanceled() public {
        Proposal memory p = _proposeSensitive();
        _pass(p);
        _queue(p);
        _assertState(p, IGovernor.ProposalState.Queued);

        bytes32 opId = _opId(p);
        vm.prank(canceller);
        timelock.cancel(opId);
        _assertState(p, IGovernor.ProposalState.Canceled);

        vm.warp(gov.proposalEta(p.id));
        bytes32 allowed = bytes32(
            (uint256(1) << uint8(IGovernor.ProposalState.Succeeded))
                | (uint256(1) << uint8(IGovernor.ProposalState.Queued))
        );
        vm.expectRevert(
            abi.encodeWithSelector(
                IGovernor.GovernorUnexpectedProposalState.selector, p.id, IGovernor.ProposalState.Canceled, allowed
            )
        );
        _execute(p);
    }

    /// @notice A sensitive proposal passes, queues, and executes end to end.
    function test_execute_sensitiveEndToEnd() public {
        Proposal memory p = _proposeSensitive();
        _pass(p);
        _queue(p);
        vm.warp(gov.proposalEta(p.id));
        _execute(p);
        _assertState(p, IGovernor.ProposalState.Executed);
        assertEq(target.feeRecipient(), other);
    }

    /// @notice A sensitive change to the Governor's own parameters executes
    ///         through the Timelock.
    function test_execute_governorSelfCallEndToEnd() public {
        Proposal memory p = _propose(address(gov), abi.encodeCall(DecdnGovernor.setAgeRampMonths, (12)));
        assertTrue(gov.isSensitive(p.id));
        _pass(p);
        _queue(p);
        vm.warp(gov.proposalEta(p.id));
        _execute(p);
        assertEq(gov.ageRampMonths(), 12);
    }
}
