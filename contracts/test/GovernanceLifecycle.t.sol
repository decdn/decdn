// SPDX-License-Identifier: MIT
pragma solidity 0.8.28;

import { Test } from "forge-std/Test.sol";
import { ERC20 } from "@openzeppelin/contracts/token/ERC20/ERC20.sol";
import { IERC20 } from "@openzeppelin/contracts/token/ERC20/IERC20.sol";
import { TimelockController } from "@openzeppelin/contracts/governance/TimelockController.sol";
import { IGovernor } from "@openzeppelin/contracts/governance/IGovernor.sol";

import { BaseProtocolDeploy } from "../script/BaseProtocolDeploy.s.sol";
import { DecdnGovernor } from "../src/DecdnGovernor.sol";
import { FeeRouter } from "../src/FeeRouter.sol";
import { OperatorRegistry } from "../src/OperatorRegistry.sol";
import { ContentBlacklist } from "../src/ContentBlacklist.sol";
import { PublisherRegistry } from "../src/PublisherRegistry.sol";

import { IMessageTransmitterV2 } from "../src/interfaces/ICctpV2.sol";
import { LoopbackCctp } from "../testnet/LoopbackCctp.sol";

import { MockEd25519Verifier } from "./mocks/MockEd25519Verifier.sol";

contract LifecycleUSDC is ERC20 {
    constructor() ERC20("USDC", "USDC") {
        _mint(msg.sender, 1_000_000_000e6);
    }

    function decimals() public pure override returns (uint8) {
        return 6;
    }
}

/// @title GovernanceLifecycleTest — full propose → vote → queue → execute for
///        every `GOVERNANCE_ROLE`-gated setter on the production contracts
///        (issue #693).
/// @notice `DecdnGovernor.t.sol` exercises vote-weight math against mocks.
///         This file deploys the real `FeeRouter`, `OperatorRegistry`,
///         `ContentBlacklist`, `PublisherRegistry`, `DecdnGovernor`, and
///         `TimelockController` through `BaseProtocolDeploy`, which hands off
///         `GOVERNANCE_ROLE` on every target to the Timelock, and asserts that
///         each setter's happy path closes through the Governor → Timelock →
///         target wiring. A bound revert surfaces through `execute()` the same
///         way for every setter, so this file checks it once end to end
///         (`setWindowEpochs`, state unchanged) and otherwise only for bounds
///         the target's own suite does not pin. Sensitive proposals
///         (`setFeeRecipient`, regional bodies, Governor targets other than
///         `setVoteCapBps`) run through the same helper, which waits for each
///         proposal's own Timelock eta.
///
/// @dev    Seeding strategy for proposal-threshold (0.1%) + quorum: three test
///         operators (`proposer`, `voter1`, `voter2`) fund a deposit and
///         register in epoch 0, so each participates from epoch 1. We then
///         walk forward 60 epochs (≈ 420 days, past the default 6-month age
///         ramp so `age_ramp == 1`). Across the trailing 13 epochs we call
///         each operator's own `FeeRouter.deposit` to populate `bytesPerEpoch`
///         for it. With equal bytes and `voteCapBps` at its 1000 bps
///         launch value, each operator's weight is capped at 1/9 of the others'
///         bytes: three operators voting `For` hold 2/9 of the window, which
///         clears the 4% ordinary quorum and the 20% sensitive quorum, and
///         `proposer` alone clears the 0.1% proposal threshold.
contract GovernanceLifecycleTest is Test, BaseProtocolDeploy {
    // -----------------------------------------------------------------
    // Constants
    // -----------------------------------------------------------------

    uint64 internal constant EPOCH = 7 days;
    uint64 internal constant WINDOW_EPOCHS = 13;
    uint64 internal constant FINAL_EPOCH = 60;
    // Matches the ADR 009 production minimum. Lifecycle helpers read each
    // proposal's eta, so a change here does not desync them.
    uint256 internal constant TIMELOCK_DELAY = 48 hours;

    /// @dev k = 1e-9: with the 1B genesis supply one Mbps burns 1 TOKEN per
    ///      epoch, so a 100 Mbps floor seat burns 100 TOKEN per epoch.
    uint256 internal constant LAUNCH_K = 1e9;
    /// @dev Covers every epoch these tests walk through with wide margin.
    uint256 internal constant OPERATOR_DEPOSIT = 100_000e18;

    // -----------------------------------------------------------------
    // Deployments
    // -----------------------------------------------------------------

    LifecycleUSDC internal usdc;
    IERC20 internal token;
    MockEd25519Verifier internal ed25519;
    OperatorRegistry internal operatorRegistry;
    FeeRouter internal router;
    ContentBlacklist internal blacklist;
    PublisherRegistry internal registry;
    TimelockController internal timelock;
    DecdnGovernor internal gov;

    // -----------------------------------------------------------------
    // Test accounts
    // -----------------------------------------------------------------

    address internal proposer = address(0xAAAA);
    address internal voter1 = address(0xBBBB);
    address internal voter2 = address(0xCCCC);
    bytes32 internal constant TERMS_HASH = keccak256("decdn operator terms v1");
    address internal multisig = address(0xC0DE);
    address internal feeRecipient = address(0xFEE);
    bytes32 internal constant REGION_DE = bytes32("DE");

    // Counter used to make each proposal description unique so identical
    // setter calls don't collide on `proposalId`.
    uint256 internal _propCounter;

    // -----------------------------------------------------------------
    // setUp — production-shaped role hand-off
    // -----------------------------------------------------------------

    function setUp() public {
        usdc = new LifecycleUSDC();
        ed25519 = new MockEd25519Verifier();
        LoopbackCctp cctp = new LoopbackCctp(0);

        DeployConfig memory cfg = DeployConfig({
            usdc: usdc,
            ed25519Verifier: ed25519,
            deployer: address(this),
            emergencyMultisig: multisig,
            // Token is minted entirely to the test harness so it can fund
            // operator deposits downstream.
            initialTokenHolder: address(this),
            betaToken: false,
            feeRecipient: feeRecipient,
            initialVetter: address(0),
            timelockDelay: TIMELOCK_DELAY,
            // Direct-to-Timelock handoff; the ADR 009 bootstrap phase is opt-in.
            bootstrapMultisig: address(0),
            launchK: LAUNCH_K,
            multiaddrUpdateCooldown: 0,
            maxMultiaddrSize: 1024,
            currentTermsHash: TERMS_HASH,
            feeRouterEpochLength: EPOCH,
            feeRouterWindowEpochs: WINDOW_EPOCHS,
            feeRouterDeliveryFloor: 1,
            cctpMessageTransmitter: IMessageTransmitterV2(address(cctp)),
            cctpTokenMessenger: address(cctp)
        });

        Deployment memory d = _runFullDeploy(cfg);
        token = d.token;
        operatorRegistry = d.operatorRegistry;
        router = d.router;
        blacklist = d.blacklist;
        registry = d.registry;
        timelock = d.timelock;
        gov = d.governor;

        _registerOperatorsAndSeedVoteWeight();
    }

    function _registerOperatorsAndSeedVoteWeight() internal {
        address[3] memory ops = [proposer, voter1, voter2];

        // Fund each operator's deposit from the harness, then register: the
        // deposit covers an epoch at the current rate, so each operator joins
        // from the next epoch. `FeeRouter.deposit` credits bytes only to a
        // participating operator. The floor seat (100 Mbps × 7-day epoch ×
        // 125_000) vastly exceeds the 1_000_000-byte fixture deposits, so the
        // ADR 036 per-epoch cap does not bind.
        token.approve(address(operatorRegistry), type(uint256).max);
        for (uint256 i = 0; i < ops.length; i++) {
            operatorRegistry.fund(ops[i], OPERATOR_DEPOSIT);
            bytes32 nodeId = bytes32(uint256(uint160(ops[i])));
            vm.prank(ops[i]);
            operatorRegistry.registerNode(nodeId, hex"", "DE", TERMS_HASH, hex"01");
            assertEq(operatorRegistry.participatingSince(ops[i]), 1, "operator does not join next epoch");
        }

        // Walk forward `FINAL_EPOCH` epochs in chronological order. Settlement
        // is recorded for the trailing `WINDOW_EPOCHS` epochs so every
        // operator's `bytesInWindow` is non-zero at the eventual proposal
        // snapshot.
        for (uint64 e = 1; e <= FINAL_EPOCH; e++) {
            vm.warp(uint256(e) * EPOCH + 1);
            if (e + WINDOW_EPOCHS > FINAL_EPOCH) {
                for (uint256 k = 0; k < ops.length; k++) {
                    // 1_000_000 bytes / 1e6 USDC unit per deposit.
                    _selfDeposit(ops[k], 1_000_000, 1e6);
                }
            }
        }

        // Sanity: each operator individually has non-zero vote weight at the
        // current snapshot AND `proposer` clears the proposal threshold. If
        // the seeding loop silently skipped any operator, every downstream
        // test would fail at `propose()` (threshold) or `queue()` (quorum)
        // with no pointer back to seeding; these asserts surface the cause
        // here.
        uint48 snap = gov.clock() - 1;
        assertGt(gov.getVotes(proposer, snap), gov.proposalThreshold(), "proposer below threshold");
        assertGt(gov.getVotes(voter1, snap), 0, "voter1 unseeded");
        assertGt(gov.getVotes(voter2, snap), 0, "voter2 unseeded");
    }

    // -----------------------------------------------------------------
    // Lifecycle helpers
    // -----------------------------------------------------------------

    /// @dev Propose `data` against `target`, vote it through with all three
    ///      operators, queue it, and warp past its Timelock eta. Gates on
    ///      `state() == Succeeded` after the voting period so a vote-tally
    ///      regression fails here with a readable message instead of
    ///      cascading into `GovernorUnexpectedProposalState` at `queue()`.
    function _passAndQueue(address target, bytes memory data)
        internal
        returns (
            uint256 proposalId,
            address[] memory targets,
            uint256[] memory values,
            bytes[] memory calldatas,
            bytes32 descHash
        )
    {
        string memory desc;
        (targets, values, calldatas, desc) = _proposalArgs(target, data);
        descHash = keccak256(bytes(desc));

        vm.prank(proposer);
        proposalId = gov.propose(targets, values, calldatas, desc);

        vm.warp(block.timestamp + gov.votingDelay() + 1);

        vm.prank(proposer);
        gov.castVote(proposalId, 1);
        vm.prank(voter1);
        gov.castVote(proposalId, 1);
        vm.prank(voter2);
        gov.castVote(proposalId, 1);

        vm.warp(block.timestamp + gov.votingPeriod() + 1);
        assertEq(uint256(gov.state(proposalId)), uint256(IGovernor.ProposalState.Succeeded), "vote did not pass");

        gov.queue(targets, values, calldatas, descHash);
        vm.warp(gov.proposalEta(proposalId) + 1);
    }

    /// @dev Run propose → vote → queue → execute against `target` with
    ///      `data`. Returns the proposal id for any post-execute asserts.
    function _runLifecycle(address target, bytes memory data) internal returns (uint256 proposalId) {
        address[] memory targets;
        uint256[] memory values;
        bytes[] memory calldatas;
        bytes32 descHash;
        (proposalId, targets, values, calldatas, descHash) = _passAndQueue(target, data);
        gov.execute(targets, values, calldatas, descHash);
        assertEq(uint256(gov.state(proposalId)), uint256(IGovernor.ProposalState.Executed), "not executed");
    }

    /// @dev Same shape as `_runLifecycle` but asserts `execute()` reverts with
    ///      `expectedRevert`. OZ's `TimelockController._execute` calls
    ///      `Address.verifyCallResult`, which bubbles the inner revert payload
    ///      verbatim when returndata is non-empty (custom errors always carry
    ///      returndata), so the asserted payload is the target's bare
    ///      selector + args.
    function _runLifecycleExpectExecuteRevert(address target, bytes memory data, bytes memory expectedRevert) internal {
        (, address[] memory targets, uint256[] memory values, bytes[] memory calldatas, bytes32 descHash) =
            _passAndQueue(target, data);
        vm.expectRevert(expectedRevert);
        gov.execute(targets, values, calldatas, descHash);
    }

    function _proposalArgs(address target, bytes memory data)
        internal
        returns (address[] memory targets, uint256[] memory values, bytes[] memory calldatas, string memory desc)
    {
        targets = new address[](1);
        targets[0] = target;
        values = new uint256[](1);
        values[0] = 0;
        calldatas = new bytes[](1);
        calldatas[0] = data;
        _propCounter++;
        desc = string(abi.encodePacked("lifecycle proposal #", vm.toString(_propCounter)));
    }

    /// @dev `op` deposits `amount` USDC from the harness for itself: a direct
    ///      deposit credits only its caller.
    function _selfDeposit(address op, uint256 servedBytes, uint256 amount) internal {
        usdc.transfer(op, amount);
        vm.startPrank(op);
        usdc.approve(address(router), amount);
        router.deposit(servedBytes, amount);
        vm.stopPrank();
    }

    // =================================================================
    // FeeRouter (4 setters)
    // =================================================================

    // -----------------------------------------------------------------
    // Vote weight against the real OperatorRegistry
    // -----------------------------------------------------------------

    /// @notice A lapse ends the run, so the operator's vote weight drops to 0
    ///         although its window still holds credited bytes.
    function test_votes_lapseZeroesWeight() public {
        uint48 snap = gov.clock() - 1;
        assertGt(gov.getVotes(voter2, snap), 0);
        assertGt(router.bytesInWindow(voter2, uint64(block.timestamp / EPOCH) - 1, WINDOW_EPOCHS), 0);

        // The current epoch is paid; nothing is left for the next one.
        vm.prank(voter2);
        operatorRegistry.withdraw(type(uint256).max, voter2);
        vm.warp(block.timestamp + EPOCH);

        assertEq(operatorRegistry.participatingSince(voter2), 0);
        assertEq(gov.getVotes(voter2, gov.clock() - 1), 0, "a lapsed operator has no vote weight");
        assertGt(gov.getVotes(voter1, gov.clock() - 1), 0, "other operators keep theirs");
    }

    /// @notice `migrate` restarts tenure at the current epoch. The old address
    ///         loses its vote weight, and the new one builds weight only from
    ///         bytes credited to it, ramped from the migration epoch.
    function test_votes_migrateRestartsTenure() public {
        uint256 newPk = 0xBEEF;
        address moved = vm.addr(newPk);
        uint64 epoch = uint64(block.timestamp / EPOCH);
        uint256 before = gov.getVotes(voter1, gov.clock() - 1);
        assertGt(before, 0);

        (uint8 v, bytes32 r, bytes32 s) = vm.sign(newPk, operatorRegistry.migrationDigest(voter1, moved));
        vm.prank(voter1);
        operatorRegistry.migrate(moved, abi.encodePacked(r, s, v));

        assertEq(operatorRegistry.participatingSince(moved), epoch, "tenure restarts at the current epoch");
        assertEq(gov.getVotes(voter1, gov.clock() - 1), 0, "the old address has no vote weight");
        assertEq(gov.getVotes(moved, gov.clock() - 1), 0, "the window's bytes stay with the old address");

        for (uint256 i = 0; i < 3; i++) {
            _selfDeposit(moved, 1_000_000, 1e6);
            _selfDeposit(voter2, 1_000_000, 1e6);
            vm.warp(block.timestamp + EPOCH);
        }
        uint256 movedVotes = gov.getVotes(moved, gov.clock() - 1);
        assertGt(movedVotes, 0, "bytes credited after the move count");
        assertLt(movedVotes, 3_000_000, "the ramp restarts: three epochs of tenure are far from full weight");
        assertLt(movedVotes, gov.getVotes(voter2, gov.clock() - 1));
    }

    /// @notice After `migrate`, the old address's window bytes count as the
    ///         new address's own in its share cap, so they never raise that
    ///         cap (#3118). The new address serves far above the cap, so the
    ///         cap sets its weight.
    function test_votes_migratePredecessorBytesDoNotRaiseTheCap() public {
        uint256 newPk = 0xBEEF;
        address moved = vm.addr(newPk);
        (uint8 v, bytes32 r, bytes32 s) = vm.sign(newPk, operatorRegistry.migrationDigest(voter1, moved));
        vm.prank(voter1);
        operatorRegistry.migrate(moved, abi.encodePacked(r, s, v));

        // The run starts paying capacity for `moved` from the next epoch.
        vm.warp(block.timestamp + EPOCH);
        for (uint256 i = 0; i < 7; i++) {
            _selfDeposit(moved, 5_000_000, 5e6);
            _selfDeposit(voter2, 1_000_000, 1e6);
            _selfDeposit(proposer, 1_000_000, 1e6);
            vm.warp(block.timestamp + EPOCH);
        }

        uint48 snap = gov.clock() - 1;
        uint64 endEpoch = uint64(snap / EPOCH) - 1;
        uint256 predecessor = router.bytesInWindow(voter1, endEpoch, WINDOW_EPOCHS);
        uint256 served = router.bytesInWindow(moved, endEpoch, WINDOW_EPOCHS);
        uint256 total = router.totalBytesInWindow(endEpoch, WINDOW_EPOCHS);
        assertGt(predecessor, 0, "the window still holds the old address's bytes");

        uint256 capBps = gov.voteCapBpsAt(snap);
        uint256 cap = ((total - predecessor - served) * capBps) / (10_000 - capBps);
        assertLt(cap, served, "the cap binds");
        uint256 start = uint256(operatorRegistry.participatingSince(moved)) * EPOCH;
        uint256 ramp = ((snap - start) * 1e18) / (gov.ageRampMonthsAt(snap) * 30 days);
        assertEq(gov.getVotes(moved, snap), (cap * ramp) / 1e18);
    }

    function test_lifecycle_FeeRouter_setDeliveryFloor_happy() public {
        uint256 id = _runLifecycle(address(router), abi.encodeCall(FeeRouter.setDeliveryFloor, (uint256(250))));
        assertFalse(gov.isSensitive(id));
        assertEq(router.deliveryFloor(), 250);
    }

    function test_lifecycle_FeeRouter_setFeeRecipient_happy() public {
        address newAddr = address(0xD8);
        uint256 id = _runLifecycle(address(router), abi.encodeCall(FeeRouter.setFeeRecipient, (newAddr)));
        assertTrue(gov.isSensitive(id));
        assertEq(router.feeRecipient(), newAddr);
    }

    function test_lifecycle_FeeRouter_setKnownPool_happy() public {
        address adapter = address(0xCAFE);
        address pool = address(0x9001);
        uint256 id = _runLifecycle(address(router), abi.encodeCall(FeeRouter.setKnownPool, (adapter, 3, pool, true)));
        assertFalse(gov.isSensitive(id));
        assertTrue(router.isKnownPool(adapter, 3, pool));
    }

    function test_lifecycle_FeeRouter_setWindowEpochs_happy() public {
        _runLifecycle(address(router), abi.encodeCall(FeeRouter.setWindowEpochs, (uint64(20))));
        assertEq(router.windowEpochs(), 20);
    }

    function test_lifecycle_FeeRouter_setWindowEpochs_outOfBounds() public {
        _runLifecycleExpectExecuteRevert(
            address(router),
            abi.encodeCall(FeeRouter.setWindowEpochs, (uint64(27))),
            abi.encodeWithSelector(FeeRouter.WindowOutOfBounds.selector, uint64(27), uint64(4), uint64(26))
        );
        assertEq(router.windowEpochs(), WINDOW_EPOCHS);
    }

    // =================================================================
    // OperatorRegistry (6 setters)
    // =================================================================

    function test_lifecycle_OperatorRegistry_setMinDeclaredMbps_happy() public {
        _runLifecycle(address(operatorRegistry), abi.encodeCall(OperatorRegistry.setMinDeclaredMbps, (uint256(250))));
        assertEq(operatorRegistry.minDeclaredMbps(), 250);
    }

    function test_lifecycle_OperatorRegistry_setMinDeclaredMbps_outOfBounds() public {
        _runLifecycleExpectExecuteRevert(
            address(operatorRegistry),
            abi.encodeCall(OperatorRegistry.setMinDeclaredMbps, (uint256(1001))),
            abi.encodeWithSelector(
                OperatorRegistry.ParamOutOfBounds.selector, uint256(1001), uint256(100), uint256(1000)
            )
        );
    }

    /// @notice `scaleK` names the epoch it executes in, so the proposal names
    ///         the epoch its Timelock eta falls in.
    function test_lifecycle_OperatorRegistry_scaleK_happy() public {
        uint256 executeAt =
            block.timestamp + gov.votingDelay() + 1 + gov.votingPeriod() + 1 + timelock.getMinDelay() + 1;
        uint64 executeEpoch = uint64(executeAt / EPOCH);
        uint256 kBefore = operatorRegistry.k();
        _runLifecycle(address(operatorRegistry), abi.encodeCall(OperatorRegistry.scaleK, (uint256(9000), executeEpoch)));
        assertEq(operatorRegistry.k(), kBefore * 9000 / 10_000);
    }

    function test_lifecycle_OperatorRegistry_setCurrentTermsHash_happy() public {
        bytes32 newHash = keccak256("decdn operator terms v2");
        _runLifecycle(address(operatorRegistry), abi.encodeCall(OperatorRegistry.setCurrentTermsHash, (newHash)));
        assertEq(operatorRegistry.currentTermsHash(), newHash);
    }

    function test_lifecycle_OperatorRegistry_setMultiaddrUpdateCooldown_happy() public {
        _runLifecycle(address(operatorRegistry), abi.encodeCall(OperatorRegistry.setMultiaddrUpdateCooldown, (1 hours)));
        assertEq(operatorRegistry.multiaddrUpdateCooldown(), 1 hours);
    }

    function test_lifecycle_OperatorRegistry_setMultiaddrUpdateCooldown_outOfBounds() public {
        _runLifecycleExpectExecuteRevert(
            address(operatorRegistry),
            abi.encodeCall(OperatorRegistry.setMultiaddrUpdateCooldown, (uint256(2 days))),
            abi.encodeWithSelector(
                OperatorRegistry.ParamOutOfBounds.selector, uint256(2 days), uint256(0), uint256(1 days)
            )
        );
    }

    function test_lifecycle_OperatorRegistry_setMaxMultiaddrSize_happy() public {
        _runLifecycle(address(operatorRegistry), abi.encodeCall(OperatorRegistry.setMaxMultiaddrSize, (512)));
        assertEq(operatorRegistry.maxMultiaddrSize(), 512);
    }

    function test_lifecycle_OperatorRegistry_setMaxMultiaddrSize_outOfBounds() public {
        _runLifecycleExpectExecuteRevert(
            address(operatorRegistry),
            abi.encodeCall(OperatorRegistry.setMaxMultiaddrSize, (uint256(32))),
            abi.encodeWithSelector(OperatorRegistry.ParamOutOfBounds.selector, uint256(32), uint256(64), uint256(1024))
        );
    }

    // =================================================================
    // DecdnGovernor self-params (2)
    // =================================================================

    function test_lifecycle_DecdnGovernor_setVoteCapBps_happy() public {
        // Cap launches at the 1000 bps ceiling; a strict decrease to 500 succeeds.
        assertEq(gov.voteCapBps(), 1000);
        uint256 id = _runLifecycle(address(gov), abi.encodeCall(DecdnGovernor.setVoteCapBps, (uint256(500))));
        assertFalse(gov.isSensitive(id));
        assertEq(gov.voteCapBps(), 500);
    }

    function test_lifecycle_DecdnGovernor_setVoteCapBps_belowFloor() public {
        _runLifecycleExpectExecuteRevert(
            address(gov),
            abi.encodeCall(DecdnGovernor.setVoteCapBps, (uint256(50))),
            abi.encodeWithSelector(DecdnGovernor.ParamOutOfBounds.selector, uint256(50), uint256(100), uint256(1000))
        );
    }

    function test_lifecycle_DecdnGovernor_setVoteCapBps_increaseReverts() public {
        // Cap is decrease-only: raising it above the current 1000 reverts.
        _runLifecycleExpectExecuteRevert(
            address(gov),
            abi.encodeCall(DecdnGovernor.setVoteCapBps, (uint256(1500))),
            abi.encodeWithSelector(DecdnGovernor.VoteCapNotDecreasing.selector, uint256(1500), uint256(1000))
        );
    }

    function test_lifecycle_DecdnGovernor_setVoteCapBps_noOpReverts() public {
        // Setting the cap to its current value is not a decrease and reverts.
        _runLifecycleExpectExecuteRevert(
            address(gov),
            abi.encodeCall(DecdnGovernor.setVoteCapBps, (uint256(1000))),
            abi.encodeWithSelector(DecdnGovernor.VoteCapNotDecreasing.selector, uint256(1000), uint256(1000))
        );
    }

    function test_lifecycle_DecdnGovernor_setAgeRampMonths_happy() public {
        uint256 id = _runLifecycle(address(gov), abi.encodeCall(DecdnGovernor.setAgeRampMonths, (uint256(12))));
        assertTrue(gov.isSensitive(id));
        assertEq(gov.ageRampMonths(), 12);
    }

    function test_lifecycle_DecdnGovernor_setAgeRampMonths_outOfBounds() public {
        _runLifecycleExpectExecuteRevert(
            address(gov),
            abi.encodeCall(DecdnGovernor.setAgeRampMonths, (uint256(25))),
            abi.encodeWithSelector(DecdnGovernor.ParamOutOfBounds.selector, uint256(25), uint256(1), uint256(24))
        );
    }

    // =================================================================
    // ContentBlacklist (2 setters)
    // =================================================================

    function test_lifecycle_ContentBlacklist_registerRegionalBody_happy() public {
        address regionalBody = address(0xEEEE01);
        uint256 id = _runLifecycle(
            address(blacklist), abi.encodeCall(ContentBlacklist.registerRegionalBody, (REGION_DE, regionalBody))
        );
        assertTrue(gov.isSensitive(id));
        assertEq(blacklist.regionalBodyOf(REGION_DE), regionalBody);
        assertEq(blacklist.regionOfBody(regionalBody), REGION_DE);

        // The registered body writes its region's list directly, with no proposal.
        bytes32 tag = keccak256("tag");
        vm.prank(regionalBody);
        blacklist.addTag(REGION_DE, tag, keccak256("notice"));
        assertTrue(blacklist.isTagged(REGION_DE, tag));
    }

    function test_lifecycle_ContentBlacklist_registerRegionalBody_outOfBounds() public {
        _runLifecycleExpectExecuteRevert(
            address(blacklist),
            abi.encodeCall(ContentBlacklist.registerRegionalBody, (REGION_DE, address(0))),
            abi.encodeWithSelector(ContentBlacklist.ZeroAddress.selector)
        );
    }

    function test_lifecycle_ContentBlacklist_deregisterRegionalBody_happy() public {
        address regionalBody = address(0xEEEE02);
        _runLifecycle(
            address(blacklist), abi.encodeCall(ContentBlacklist.registerRegionalBody, (REGION_DE, regionalBody))
        );
        uint256 id =
            _runLifecycle(address(blacklist), abi.encodeCall(ContentBlacklist.deregisterRegionalBody, (REGION_DE)));
        assertTrue(gov.isSensitive(id));
        assertEq(blacklist.regionalBodyOf(REGION_DE), address(0));
        assertEq(blacklist.regionOfBody(regionalBody), bytes32(0));
    }

    function test_lifecycle_ContentBlacklist_deregisterRegionalBody_outOfBounds() public {
        _runLifecycleExpectExecuteRevert(
            address(blacklist),
            abi.encodeCall(ContentBlacklist.deregisterRegionalBody, (REGION_DE)),
            abi.encodeWithSelector(ContentBlacklist.RegionalBodyNotRegistered.selector, REGION_DE)
        );
    }

    // =================================================================
    // PublisherRegistry (1 setter)
    // =================================================================

    function test_lifecycle_PublisherRegistry_setMaxNamespacesPerPublisher_happy() public {
        _runLifecycle(address(registry), abi.encodeCall(PublisherRegistry.setMaxNamespacesPerPublisher, (uint256(500))));
        assertEq(registry.maxNamespacesPerPublisher(), 500);
    }
}
