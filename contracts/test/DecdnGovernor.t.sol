// SPDX-License-Identifier: MIT
pragma solidity 0.8.28;

import { Test } from "forge-std/Test.sol";
import { IGovernor } from "@openzeppelin/contracts/governance/IGovernor.sol";
import { TimelockController } from "@openzeppelin/contracts/governance/TimelockController.sol";
import { Checkpoints } from "@openzeppelin/contracts/utils/structs/Checkpoints.sol";

import { DecdnGovernor } from "../src/DecdnGovernor.sol";
import { IFeeRouter } from "../src/interfaces/IFeeRouter.sol";
import { IOperatorRegistry } from "../src/interfaces/IOperatorRegistry.sol";

import { MockFeeRouter } from "./mocks/MockFeeRouter.sol";
import { MockOperatorRegistry } from "./mocks/MockOperatorRegistry.sol";

/// @notice DecdnGovernor subclass that exposes a privileged push helper for
///         the `_voteCapBpsHistory` Trace208 — used to exercise the I4
///         snapshot semantics without staging a full propose/vote/queue/
///         execute dance. The production `setVoteCapBps` is timelock-gated;
///         testing the read path (`voteCapBpsAt(historicalTp)` returns the
///         prior value after a later push) only requires that we can push
///         from two distinct timepoints — the gate and decrease-only bounds
///         are verified independently by the `GovernanceLifecycle` timelock
///         tests.
contract TestableDecdnGovernor is DecdnGovernor {
    using Checkpoints for Checkpoints.Trace208;

    constructor(IFeeRouter f, IOperatorRegistry r, TimelockController t) DecdnGovernor(f, r, t) { }

    function pushVoteCapBpsForTest(uint208 value) external {
        // slither-disable-next-line unused-return
        _voteCapBpsHistory.push(clock(), value);
    }

    /// @notice Companion to `pushVoteCapBpsForTest` — exposes the
    ///         `_ageRampMonthsHistory` Trace208 so we can stage two distinct
    ///         age-ramp values at two distinct timepoints and verify the
    ///         historical-read invariant without the full propose/queue/
    ///         execute timelock dance.
    function pushAgeRampMonthsForTest(uint208 value) external {
        // slither-disable-next-line unused-return
        _ageRampMonthsHistory.push(clock(), value);
    }
}

/// @title DecdnGovernor smoke tests
/// @notice Exercises the ADR 036 `_getVotes` formula in isolation using mock
///         `FeeRouter` + `OperatorRegistry` so the vote-weight math is
///         decoupled from real settlement state. Tests cover: served-bytes
///         path, per-operator cap, the tenure ramp from `participatingSince`,
///         and quorum / threshold derivation from `totalBytesInWindow`.
contract DecdnGovernorTest is Test {
    MockFeeRouter internal feeRouter;
    MockOperatorRegistry internal registry;
    TimelockController internal timelock;
    DecdnGovernor internal gov;

    address internal operator = address(0xB0B);

    uint64 internal constant EPOCH = 7 days;
    uint64 internal constant WINDOW = 13;

    function setUp() public {
        feeRouter = new MockFeeRouter(WINDOW, EPOCH);
        registry = new MockOperatorRegistry(EPOCH);

        address[] memory empty = new address[](0);
        address[] memory exec = new address[](1);
        exec[0] = address(0);
        timelock = new TimelockController(2 days, empty, exec, address(this));

        gov = new DecdnGovernor(IFeeRouter(address(feeRouter)), IOperatorRegistry(address(registry)), timelock);
    }

    function test_constructor_rejectsZeroAddresses() public {
        IFeeRouter f = IFeeRouter(address(feeRouter));
        IOperatorRegistry r = IOperatorRegistry(address(registry));
        vm.expectRevert(DecdnGovernor.ZeroFeeRouter.selector);
        new DecdnGovernor(IFeeRouter(address(0)), r, timelock);
        vm.expectRevert(DecdnGovernor.ZeroOperatorRegistry.selector);
        new DecdnGovernor(f, IOperatorRegistry(address(0)), timelock);
        vm.expectRevert(DecdnGovernor.ZeroTimelock.selector);
        new DecdnGovernor(f, r, TimelockController(payable(address(0))));
    }

    function test_constructor_wiresSources() public view {
        assertEq(address(gov.feeRouter()), address(feeRouter));
        assertEq(address(gov.operatorRegistry()), address(registry));
        assertEq(gov.timelock(), address(timelock));
    }

    function test_getVotes_zeroWithoutParticipation() public view {
        // `participatingSince` is 0 → age_ramp returns 0 → vote weight 0.
        assertEq(gov.getVotes(operator, EPOCH * 20), 0);
    }

    // Base time is a whole number of epochs, so a run that starts at epoch
    // `(BASE - 90 days) / EPOCH` sits exactly half way up the 180-day ramp.
    // Bytes are seeded at the last fully-elapsed epoch (`tp / EPOCH - 1`),
    // which is the window endpoint the Governor reads (#847): settlements in
    // the in-progress epoch (`tp / EPOCH`) are not counted.
    uint256 internal constant BASE = 720 days;
    uint256 internal immutable tp = BASE + 1;

    /// @dev A run old enough for the full ramp at `tp`.
    uint64 internal constant FULL_RAMP_SINCE = 1;
    /// @dev A run 90 days old at `BASE`: half the default 6-month ramp.
    uint64 internal constant HALF_RAMP_SINCE = uint64((BASE - 90 days) / EPOCH);

    /// @dev Epoch the vote window ends on: the last fully-elapsed epoch as of `tp`.
    function _endEpoch() internal view returns (uint64) {
        return uint64(tp / EPOCH) - 1;
    }

    function _setBytesAtTimepoint(address op, uint256 served, uint256 total) internal {
        uint64 e = _endEpoch();
        feeRouter.setBytes(op, e, served);
        feeRouter.setTotalBytes(e, total);
        // Ample declared capacity so the ADR 036 per-epoch cap does not bind for
        // the small byte fixtures these tests use; cap-binding is covered
        // explicitly in the declared-capacity tests below.
        registry.setDeclaredMbpsAtEpoch(op, e, 1000);
    }

    /// @notice The share cap is sized from the other operators' bytes, so an
    ///         operator's own (possibly self-dealt) bytes never raise its cap.
    function test_getVotes_ownBytesDoNotRaiseTheCap() public {
        vm.warp(BASE + 2);
        registry.setParticipatingSince(operator, FULL_RAMP_SINCE);
        _setBytesAtTimepoint(operator, 500_000, 1_000_000);
        // others = 500k; cap = 500k × 1000 / 9000 = 55_555, which is 10% of
        // (others + cap). A total-based cap would have allowed 100k.
        assertEq(gov.getVotes(operator, tp), 55_555);
    }

    /// @notice `FeeRouter` keeps a migrated address's bytes under that
    ///         address, and they stay in the window total. The cap counts them
    ///         as the successor's own, so they never raise the successor's cap
    ///         (#3118).
    function test_getVotes_predecessorBytesDoNotRaiseTheCap() public {
        vm.warp(BASE + 2);
        address moved = address(0xB0B2);
        address other = address(0xCAFE);
        uint64 e = _endEpoch();
        registry.setMigratedTo(operator, moved);
        registry.setParticipatingSince(moved, FULL_RAMP_SINCE);
        registry.setDeclaredMbpsAtEpoch(moved, e, 1000);

        feeRouter.setBytes(operator, e - 8, 500_000); // served before the move
        feeRouter.setBytes(moved, e, 300_000);
        feeRouter.setBytes(other, e, 1_000_000);
        feeRouter.setTotalBytes(e - 8, 500_000);
        feeRouter.setTotalBytes(e, 1_300_000);

        // own = 500k + 300k; others = 1M; cap = 1M × 1000 / 9000 = 111_111.
        // Counting the predecessor's bytes as others would allow 166_666.
        assertEq(gov.getVotes(moved, tp), 111_111);
    }

    /// @notice A predecessor's bytes lower the successor's cap but never count
    ///         toward its served bytes.
    function test_getVotes_predecessorBytesDoNotCountAsServed() public {
        vm.warp(BASE + 2);
        address moved = address(0xB0B2);
        address other = address(0xCAFE);
        uint64 e = _endEpoch();
        registry.setMigratedTo(operator, moved);
        registry.setParticipatingSince(moved, FULL_RAMP_SINCE);
        registry.setDeclaredMbpsAtEpoch(moved, e, 1000);

        feeRouter.setBytes(operator, e - 8, 500_000);
        feeRouter.setBytes(moved, e, 300_000);
        feeRouter.setBytes(other, e, 100_000_000);
        feeRouter.setTotalBytes(e - 8, 500_000);
        feeRouter.setTotalBytes(e, 100_300_000);

        // cap = 100M × 1000 / 9000 ≫ 800k, so served alone sets the weight.
        assertEq(gov.getVotes(moved, tp), 300_000);
    }

    /// @notice The cap counts every address in a chain of migrations as the
    ///         operator's own.
    function test_getVotes_predecessorChainBytesDoNotRaiseTheCap() public {
        vm.warp(BASE + 2);
        address second = address(0xB0B2);
        address third = address(0xB0B3);
        address other = address(0xCAFE);
        uint64 e = _endEpoch();
        registry.setMigratedTo(operator, second);
        registry.setMigratedTo(second, third);
        registry.setParticipatingSince(third, FULL_RAMP_SINCE);
        registry.setDeclaredMbpsAtEpoch(third, e, 1000);

        feeRouter.setBytes(operator, e - 10, 400_000);
        feeRouter.setBytes(second, e - 5, 400_000);
        feeRouter.setBytes(third, e, 300_000);
        feeRouter.setBytes(other, e, 1_000_000);
        feeRouter.setTotalBytes(e - 10, 400_000);
        feeRouter.setTotalBytes(e - 5, 400_000);
        feeRouter.setTotalBytes(e, 1_300_000);

        // own = 1.1M; others = 1M; cap = 111_111. One hop alone would allow
        // 155_555.
        assertEq(gov.getVotes(third, tp), 111_111);
    }

    function test_getVotes_uncappedWhenBelowCap() public {
        vm.warp(BASE + 2);
        registry.setParticipatingSince(operator, FULL_RAMP_SINCE);
        _setBytesAtTimepoint(operator, 10_000, 1_000_000);
        // 10k / 1M = 1% raw < 10% cap → 10k. Full ramp → 10k.
        assertEq(gov.getVotes(operator, tp), 10_000);
    }

    /// @notice Tenure starts at the first second of the `participatingSince`
    ///         epoch: `since × epochLength`.
    function test_getVotes_halfRamp() public {
        vm.warp(BASE + 2);
        // 90 days / 180 days = 0.5 ramp.
        registry.setParticipatingSince(operator, HALF_RAMP_SINCE);
        assertEq(uint256(HALF_RAMP_SINCE) * EPOCH, BASE - 90 days);
        _setBytesAtTimepoint(operator, 10_000, 1_000_000);
        // 10k raw (below cap) * 0.5 = 5_000.
        assertEq(gov.getVotes(operator, tp), 5000);
    }

    /// @notice A run that starts after the snapshot holds no weight at it.
    function test_getVotes_runStartingAfterSnapshotIsZero() public {
        vm.warp(BASE + 2);
        registry.setParticipatingSince(operator, uint64(tp / EPOCH) + 1);
        _setBytesAtTimepoint(operator, 10_000, 1_000_000);
        assertEq(gov.getVotes(operator, tp), 0);
    }

    function test_quorum_isFourPercentOfTotalBytesInWindow() public {
        vm.warp(BASE + 2);
        // Seed the last fully-elapsed epoch the window reads (#847).
        feeRouter.setTotalBytes(_endEpoch(), 1_000_000);
        assertEq(gov.quorum(tp), 40_000);
    }

    function test_proposalThreshold_isPointOnePercent() public {
        vm.warp(BASE + 2);
        // proposalThreshold uses clock() - 1 = block.timestamp - 1, and reads
        // the last fully-elapsed epoch of that snapshot (#847).
        feeRouter.setTotalBytes(uint64((block.timestamp - 1) / EPOCH) - 1, 1_000_000);
        assertEq(gov.proposalThreshold(), 1000);
    }

    /// @notice `setVoteCapBps` is gated on `onlyGovernance` (timelock
    ///         executor). A direct call from the test contract must revert
    ///         with the explicit `GovernorOnlyExecutor` selector. The arg
    ///         `500` is a strict decrease from the 1000 bps launch value, so
    ///         the only reachable revert path is the role guard; decrease-only
    ///         and bounds enforcement on the executor path are covered by the
    ///         timelock propose/queue/execute tests in `GovernanceLifecycle`.
    function test_setVoteCapBps_revertsWithoutTimelockCaller() public {
        vm.expectRevert(abi.encodeWithSelector(IGovernor.GovernorOnlyExecutor.selector, address(this)));
        gov.setVoteCapBps(500);
    }

    /// @notice Companion access-control test — `setAgeRampMonths` is gated
    ///         on `onlyGovernance` (timelock executor). A direct call from
    ///         the test contract must revert with the explicit
    ///         `GovernorOnlyExecutor` selector; see the rationale on
    ///         `test_setVoteCapBps_revertsWithoutTimelockCaller`.
    function test_setAgeRampMonths_revertsWithoutTimelockCaller() public {
        vm.expectRevert(abi.encodeWithSelector(IGovernor.GovernorOnlyExecutor.selector, address(this)));
        gov.setAgeRampMonths(6);
    }

    /// @notice I4 companion — a later `setAgeRampMonths` push must NOT shift
    ///         the vote weight read at an earlier `timepoint`. Mirrors the
    ///         `voteCapBps` historical-read invariant: in-flight proposals
    ///         must read the age-ramp value that was canonical at their
    ///         snapshot timepoint, not the live value.
    function test_ageRampMonthsAt_preservesPriorReadAfterLaterPush() public {
        TestableDecdnGovernor t =
            new TestableDecdnGovernor(IFeeRouter(address(feeRouter)), IOperatorRegistry(address(registry)), timelock);

        // Half-age operator: a 90-day run under the default 6-month
        // (180-day) ramp = 0.5 multiplier on 10k served = 5k weight.
        vm.warp(BASE + 2);
        registry.setParticipatingSince(operator, HALF_RAMP_SINCE);
        _setBytesAtTimepoint(operator, 10_000, 1_000_000);

        uint48 historicalTp = uint48(block.timestamp);
        uint256 historicalWeight = t.getVotes(operator, historicalTp);
        assertEq(historicalWeight, 5000);
        assertEq(t.ageRampMonthsAt(historicalTp), 6);

        // Warp forward and push a longer age-ramp (12 months: the operator
        // would drop from half ramp to a quarter at 90 days).
        vm.warp(block.timestamp + 30 days);
        t.pushAgeRampMonthsForTest(12);

        assertEq(t.ageRampMonths(), 12);
        assertEq(t.ageRampMonthsAt(historicalTp), 6);

        // Vote weight at the historical timepoint must still see the 6-month
        // ramp (half multiplier on 10k = 5k), not the new 12-month ramp.
        assertEq(t.getVotes(operator, historicalTp), historicalWeight);
    }

    /// @notice I4 regression — a later `setVoteCapBps` push must NOT shift
    ///         the vote weight read at an earlier `timepoint`. Without the
    ///         Trace208 checkpointing (and `voteCapBpsAt(timepoint)` reads
    ///         in `_cappedServed`), a mid-proposal governance change to the
    ///         per-operator cap would retroactively re-anchor every active
    ///         proposal's weights. This test deploys the privileged-push
    ///         subclass so we can stage two distinct cap values at two
    ///         distinct timepoints without the timelock dance.
    function test_voteCapBpsAt_preservesPriorReadAfterLaterPush() public {
        TestableDecdnGovernor t =
            new TestableDecdnGovernor(IFeeRouter(address(feeRouter)), IOperatorRegistry(address(registry)), timelock);

        // Stage the operator with substantial served-bytes at the historical
        // timepoint. Use full ramp so weight = capped serve directly.
        vm.warp(BASE + 2);
        registry.setParticipatingSince(operator, FULL_RAMP_SINCE);
        _setBytesAtTimepoint(operator, 100_000, 1_000_000);

        // Capture the historical timepoint and the weight at the seeded
        // cap (1000 bps = 10% of 1_000_000 = 100_000).
        uint48 historicalTp = uint48(block.timestamp);
        uint256 historicalWeight = t.getVotes(operator, historicalTp);
        assertEq(historicalWeight, 100_000);
        assertEq(t.voteCapBpsAt(historicalTp), 1000);

        // Warp forward and push a tighter cap (200 bps). Any reader that
        // looked at `voteCapBps()` live would now see 200; the I4 invariant
        // says historical reads MUST stay at 1000.
        vm.warp(block.timestamp + 30 days);
        t.pushVoteCapBpsForTest(200);

        // Latest is 200, but the snapshot read returns the prior 1000.
        assertEq(t.voteCapBps(), 200);
        assertEq(t.voteCapBpsAt(historicalTp), 1000);

        // The weight at the historical timepoint is unchanged: `_cappedServed`
        // consults `voteCapBpsAt(tp)`, not `voteCapBps()`.
        assertEq(t.getVotes(operator, historicalTp), historicalWeight);
    }

    /// @notice #847 — a settlement landing in the in-progress epoch
    ///         (`tp / EPOCH`) after a proposal snapshot does not change the
    ///         weight read at that snapshot. The window ends at the last
    ///         fully-elapsed epoch and `deposit` only ever writes the current
    ///         bucket, so the snapshot read is immutable.
    function test_getVotes_immuneToCurrentEpochSettlement() public {
        vm.warp(BASE + 2);
        registry.setParticipatingSince(operator, FULL_RAMP_SINCE);
        _setBytesAtTimepoint(operator, 100_000, 1_000_000);

        uint256 w0 = gov.getVotes(operator, tp);
        assertEq(w0, 100_000); // 10% cap of 1M, full ramp.

        // Simulate a mid-vote settlement: the node settles a large byte count
        // into the CURRENT (in-progress) epoch bucket — the mock analogue of
        // `FeeRouter.deposit` writing `block.timestamp / epochLength`.
        uint64 currentEpoch = uint64(tp / EPOCH);
        feeRouter.setBytes(operator, currentEpoch, 1_000_000_000);
        feeRouter.setTotalBytes(currentEpoch, 1_000_000_000);

        // Weight at the snapshot is unchanged — the current epoch is excluded.
        assertEq(gov.getVotes(operator, tp), w0);
        // Quorum (also windowed) is likewise unaffected by the in-progress epoch.
        assertEq(gov.quorum(tp), 40_000);
    }

    /// @notice `participatingSince` is read live, so an operator whose run
    ///         ends after a snapshot (a lapse or a deregistration) and starts
    ///         again holds 0 weight at that snapshot: the new run postdates it.
    function test_getVotes_tenureResetAfterSnapshotZeroesWeight() public {
        vm.warp(BASE + 2);
        registry.setParticipatingSince(operator, FULL_RAMP_SINCE);
        _setBytesAtTimepoint(operator, 100_000, 1_000_000);
        assertEq(gov.getVotes(operator, tp), 100_000, "setup: full weight at the snapshot");

        // The run ends.
        vm.warp(BASE + 10);
        registry.setParticipatingSince(operator, 0);
        assertEq(gov.getVotes(operator, tp), 0, "no run, no weight");

        // The operator rejoins: the new run starts at the next epoch, after `tp`.
        vm.warp(BASE + 20);
        registry.setParticipatingSince(operator, uint64((BASE + 20) / EPOCH) + 1);
        assertEq(gov.getVotes(operator, tp), 0, "the new run postdates the snapshot");
    }

    /// @notice #847 edge — before any epoch has fully elapsed (snapshot inside
    ///         epoch 0), the window is empty: weight, quorum, and threshold all
    ///         return 0 without underflowing `uint64` in `_endEpoch`.
    function test_getVotes_zeroBeforeFirstElapsedEpoch() public {
        // A timepoint strictly inside epoch 0.
        uint256 early = EPOCH - 1;
        registry.setParticipatingSince(operator, 0);
        // Even with bytes seeded in epoch 0, nothing is counted yet.
        feeRouter.setBytes(operator, 0, 100_000);
        feeRouter.setTotalBytes(0, 1_000_000);

        assertEq(gov.getVotes(operator, early), 0);
        assertEq(gov.quorum(early), 0);

        // proposalThreshold reads `clock() - 1`; warp into epoch 0 so the
        // snapshot is still pre-first-elapsed-epoch.
        vm.warp(EPOCH - 1);
        assertEq(gov.proposalThreshold(), 0);
    }

    /// @notice #847 — an operator whose bytes are ONLY in the in-progress epoch
    ///         (none in any elapsed epoch) reads exactly 0 weight and contributes
    ///         0 to quorum.
    function test_getVotes_inProgressOnlyBytesReadZero() public {
        vm.warp(BASE + 2);
        registry.setParticipatingSince(operator, FULL_RAMP_SINCE);

        // Bytes exist only in the current (in-progress) epoch — nothing elapsed.
        uint64 currentEpoch = uint64(tp / EPOCH);
        feeRouter.setBytes(operator, currentEpoch, 100_000);
        feeRouter.setTotalBytes(currentEpoch, 1_000_000);

        assertEq(gov.getVotes(operator, tp), 0);
        assertEq(gov.quorum(tp), 0);
    }

    // ADR 036 § Formula — declared-capacity cap. `declaredMbps × epochLength ×
    // 125_000` is the max bytes the declared line could deliver in an epoch.
    // Short-epoch (1s) harness so the cap is hand-sized: 1 Mbps × 1 s × 125_000
    // = 125_000 bytes. participatingSince = 1 (tenure from second 1) + tp2 =
    // 400 days ⇒ full ramp.
    function _shortEpochGovernor() internal returns (MockFeeRouter fr, MockOperatorRegistry r, DecdnGovernor g) {
        fr = new MockFeeRouter(WINDOW, 1);
        r = new MockOperatorRegistry(1);
        g = new DecdnGovernor(IFeeRouter(address(fr)), IOperatorRegistry(address(r)), timelock);
    }

    function test_getVotes_capsAtDeclaredCapacity_shortEpoch() public {
        (MockFeeRouter fr, MockOperatorRegistry r, DecdnGovernor g) = _shortEpochGovernor();

        uint256 tp2 = 400 days; // full age ramp (horizon 180 days)
        uint64 e = uint64(tp2) - 1; // epochLength 1s → last fully-elapsed epoch
        r.setParticipatingSince(operator, 1);

        fr.setBytes(operator, e, 300_000); // served above the capacity cap
        fr.setTotalBytes(e, 1_000_000_000); // 10% share cap = 100_000_000 ≫ served
        r.setDeclaredMbpsAtEpoch(operator, e, 1); // cap = 1 × 1 × 125_000 = 125_000

        // min(served 300_000, capacityCap 125_000, shareCap 100_000_000) = 125_000.
        assertEq(g.getVotes(operator, tp2), 125_000);
    }

    function test_getVotes_burstFair_onlyOverLineEpochClipped() public {
        (MockFeeRouter fr, MockOperatorRegistry r, DecdnGovernor g) = _shortEpochGovernor();

        uint256 tp2 = 400 days;
        uint64 end = uint64(tp2) - 1;
        r.setParticipatingSince(operator, 1);

        // Epoch `end`: 300k served, cap 125k → clipped to 125k.
        fr.setBytes(operator, end, 300_000);
        r.setDeclaredMbpsAtEpoch(operator, end, 1); // 125_000
        // Epoch `end-1`: 50k served, cap 125k → full 50k (under line, untouched).
        fr.setBytes(operator, end - 1, 50_000);
        r.setDeclaredMbpsAtEpoch(operator, end - 1, 1);
        fr.setTotalBytes(end, 1_000_000_000); // share cap non-binding

        // 125_000 + 50_000 = 175_000; no cross-epoch penalty.
        assertEq(g.getVotes(operator, tp2), 175_000);
    }

    function test_getVotes_zeroDeclaredCapacity_zeroWeight() public {
        (MockFeeRouter fr, MockOperatorRegistry r, DecdnGovernor g) = _shortEpochGovernor();

        uint256 tp2 = 400 days;
        uint64 e = uint64(tp2) - 1;
        r.setParticipatingSince(operator, 1); // full ramp, so the ONLY zeroing cause is the cap
        fr.setBytes(operator, e, 300_000);
        fr.setTotalBytes(e, 1_000_000_000);
        // No declared capacity anywhere in the window → cap 0 → weight 0.
        assertEq(g.getVotes(operator, tp2), 0);
    }
}
