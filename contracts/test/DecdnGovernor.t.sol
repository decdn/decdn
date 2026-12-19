// SPDX-License-Identifier: MIT
pragma solidity 0.8.28;

import { Test } from "forge-std/Test.sol";
import { IGovernor } from "@openzeppelin/contracts/governance/IGovernor.sol";
import { TimelockController } from "@openzeppelin/contracts/governance/TimelockController.sol";
import { Checkpoints } from "@openzeppelin/contracts/utils/structs/Checkpoints.sol";

import { DecdnGovernor } from "../src/DecdnGovernor.sol";
import { IOperatorRegistry } from "../src/interfaces/IOperatorRegistry.sol";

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

    constructor(IOperatorRegistry r, TimelockController t) DecdnGovernor(r, t) { }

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
/// @notice Exercises the ADR 036 `_getVotes` formula in isolation using a mock
///         `OperatorRegistry` so the vote-weight math is decoupled from real
///         registry state. Tests cover: declared-capacity weight in bit/s, the
///         per-operator share cap, the ramp of each unit of capacity over the
///         time the operator paid for it, and quorum / threshold derivation from the network capacity sum.
contract DecdnGovernorTest is Test {
    MockOperatorRegistry internal registry;
    TimelockController internal timelock;
    DecdnGovernor internal gov;

    address internal operator = address(0xB0B);

    uint64 internal constant EPOCH = 7 days;
    uint256 internal constant BITS_PER_MBIT = 1_000_000;

    function setUp() public {
        registry = new MockOperatorRegistry(EPOCH);

        address[] memory empty = new address[](0);
        address[] memory exec = new address[](1);
        exec[0] = address(0);
        timelock = new TimelockController(2 days, empty, exec, address(this));

        gov = new DecdnGovernor(IOperatorRegistry(address(registry)), timelock);
    }

    function test_constructor_rejectsZeroAddresses() public {
        IOperatorRegistry r = IOperatorRegistry(address(registry));
        vm.expectRevert(DecdnGovernor.ZeroOperatorRegistry.selector);
        new DecdnGovernor(IOperatorRegistry(address(0)), timelock);
        vm.expectRevert(DecdnGovernor.ZeroTimelock.selector);
        new DecdnGovernor(r, TimelockController(payable(address(0))));
    }

    function test_constructor_wiresSources() public view {
        assertEq(address(gov.operatorRegistry()), address(registry));
        assertEq(gov.timelock(), address(timelock));
    }

    function test_getVotes_zeroWithoutParticipation() public view {
        // Unregistered: not participating → weight 0.
        assertEq(gov.getVotes(operator, EPOCH * 20), 0);
    }

    // `HALF_RAMP_SINCE` starts a run exactly 90 days before `BASE`, which sits
    // half way up the 180-day ramp. The counted capacity is read at
    // the last fully-elapsed epoch (`tp / EPOCH - 1`). The ramp also reads the
    // in-progress epoch (`tp / EPOCH`) up to `tp`, at most at the counted
    // capacity.
    uint256 internal constant BASE = 720 days;
    uint256 internal immutable tp = BASE + 1;

    /// @dev A run old enough for the full ramp at `tp`.
    uint64 internal constant FULL_RAMP_SINCE = 1;
    /// @dev A run 90 days old at `BASE`: half the default 6-month ramp.
    uint64 internal constant HALF_RAMP_SINCE = uint64((BASE - 90 days) / EPOCH);

    /// @dev Epoch the capacity read ends on: the last fully-elapsed epoch as of `tp`.
    function _endEpoch() internal view returns (uint64) {
        return uint64(tp / EPOCH) - 1;
    }

    /// @dev `op` participates and declares `mbps`; the network sums to `totalMbps`.
    function _seed(address op, uint256 mbps, uint256 totalMbps) internal {
        registry.set(op, true, mbps);
        registry.setTotalMbps(totalMbps);
    }

    /// @notice A participating operator's weight is its declared capacity in
    ///         bit/s (here below the cap, at full ramp).
    function test_getVotes_equalsDeclaredCapacityInBitsPerSecond() public {
        vm.warp(BASE + 2);
        registry.setParticipatingSince(operator, FULL_RAMP_SINCE);
        _seed(operator, 10, 1000);
        // 10 Mbps = 10_000_000 bit/s; 1% of the network is below the 10% cap.
        assertEq(gov.getVotes(operator, tp), 10 * BITS_PER_MBIT);
    }

    /// @notice An operator that does not participate in the last elapsed epoch
    ///         has 0 weight, whatever it declared and however old its run.
    function test_getVotes_nonParticipatingOperatorHasZeroWeight() public {
        vm.warp(BASE + 2);
        registry.setParticipatingSince(operator, FULL_RAMP_SINCE);
        registry.set(operator, false, 10);
        registry.setTotalMbps(1000);
        assertEq(gov.getVotes(operator, tp), 0);

        // Participating only in the in-progress epoch does not count either.
        registry.setParticipatingAt(operator, uint64(tp / EPOCH), true);
        assertEq(gov.getVotes(operator, tp), 0);

        // Participating in the last elapsed epoch restores the weight.
        registry.setParticipatingAt(operator, _endEpoch(), true);
        assertEq(gov.getVotes(operator, tp), 10 * BITS_PER_MBIT);
    }

    /// @notice The share cap is sized from the other operators' capacity, so an
    ///         operator's own capacity never raises its cap.
    function test_getVotes_ownCapacityDoesNotRaiseTheCap() public {
        vm.warp(BASE + 2);
        registry.setParticipatingSince(operator, FULL_RAMP_SINCE);
        _seed(operator, 500, 1000);
        // others = 500 Mbps; cap = 500e6 × 1000 / 9000 = 55_555_555 bit/s, which
        // is 10% of (others + cap). A total-based cap would have allowed 100 Mbps.
        assertEq(gov.getVotes(operator, tp), 55_555_555);
    }

    /// @notice Tenure starts at the first second of the `participatingSince`
    ///         epoch: `since × epochLength`.
    function test_getVotes_halfRamp() public {
        vm.warp(BASE + 2);
        // 90 days / 180 days = 0.5 ramp.
        registry.setParticipatingSince(operator, HALF_RAMP_SINCE);
        assertEq(uint256(HALF_RAMP_SINCE) * EPOCH, BASE - 90 days);
        _seed(operator, 10, 1000);
        // 10 Mbps raw (below cap) * 0.5 = 5 Mbps.
        assertEq(gov.getVotes(operator, tp), 5 * BITS_PER_MBIT);
    }

    /// @dev `operator` pays for `mbps` in each epoch of `[first, last]`.
    function _setMbps(uint64 first, uint64 last, uint256 mbps) internal {
        for (uint64 e = first; e <= last; ++e) {
            registry.setDeclaredMbpsAtEpoch(operator, e, mbps);
        }
    }

    /// @notice Capacity added half a ramp ago counts half; the capacity that
    ///         filled the whole window counts in full.
    function test_getVotes_raiseRampsFromItsOwnEpoch() public {
        vm.warp(BASE + 2);
        registry.setParticipatingSince(operator, FULL_RAMP_SINCE);
        _seed(operator, 10, 1000);
        _setMbps(FULL_RAMP_SINCE, HALF_RAMP_SINCE - 1, 4);
        // 4 + 6 * 0.5 = 7 Mbps.
        assertEq(gov.getVotes(operator, tp), 7 * BITS_PER_MBIT);
    }

    /// @notice A cut leaves the remaining capacity its tenure, and the dropped
    ///         capacity adds nothing.
    function test_getVotes_cutKeepsTenure() public {
        vm.warp(BASE + 2);
        registry.setParticipatingSince(operator, FULL_RAMP_SINCE);
        _seed(operator, 4, 1000);
        _setMbps(FULL_RAMP_SINCE, HALF_RAMP_SINCE - 1, 10);
        assertEq(gov.getVotes(operator, tp), 4 * BITS_PER_MBIT);
    }

    /// @notice Capacity that is cut and restored loses only the epochs of the
    ///         cut.
    function test_getVotes_restoredCapacityLosesOnlyTheCutEpochs() public {
        vm.warp(BASE + 2);
        registry.setParticipatingSince(operator, FULL_RAMP_SINCE);
        _seed(operator, 10, 1000);
        _setMbps(HALF_RAMP_SINCE, HALF_RAMP_SINCE + 5, 4);
        // Six epochs are 42 of the 180 days: 10 - 6 * 42 / 180 = 8.6 Mbps.
        assertEq(gov.getVotes(operator, tp), 8_600_000);
    }

    /// @notice One epoch far above the counted capacity does not shorten the
    ///         ramp, whether the declaration or the share cap sets the count.
    function test_getVotes_spikeDoesNotShortenTheRamp() public {
        vm.warp(BASE + 2);
        registry.setParticipatingSince(operator, HALF_RAMP_SINCE);
        _seed(operator, 10, 1000);
        _setMbps(HALF_RAMP_SINCE, HALF_RAMP_SINCE, 1_000_000);
        registry.setTotalMbpsAt(HALF_RAMP_SINCE, 1_001_000);
        assertEq(gov.getVotes(operator, tp), 5 * BITS_PER_MBIT, "spike above the declaration");

        // others = 500 Mbps; the cap is 55_555_555 bit/s.
        _seed(operator, 500, 1000);
        uint256 half = uint256(55_555_555) * (90 days + 1) / 180 days;
        assertEq(gov.getVotes(operator, tp), half, "capacity above the share cap");
    }

    /// @notice An operator's own capacity in a past epoch does not raise its
    ///         share cap of that epoch.
    function test_getVotes_pastOwnCapacityDoesNotRaiseThatEpochsCap() public {
        vm.warp(BASE + 2);
        registry.setParticipatingSince(operator, FULL_RAMP_SINCE);
        _seed(operator, 10, 1000);
        // Before the half-way point: own 5,000 and others 45 Mbps, a 5 Mbps cap.
        _setMbps(FULL_RAMP_SINCE, HALF_RAMP_SINCE - 1, 5000);
        for (uint64 e = FULL_RAMP_SINCE; e < HALF_RAMP_SINCE; ++e) {
            registry.setTotalMbpsAt(e, 5045);
        }
        uint256 expected = (5 * BITS_PER_MBIT * (90 days - 1) + 10 * BITS_PER_MBIT * (90 days + 1)) / uint256(180 days);
        assertEq(gov.getVotes(operator, tp), expected);
    }

    /// @notice The share cap of the snapshot's own epoch bounds the part of
    ///         the ramp that lies in it.
    function test_getVotes_snapshotEpochHasItsOwnCap() public {
        vm.warp(BASE + 2);
        registry.setParticipatingSince(operator, FULL_RAMP_SINCE);
        _seed(operator, 10, 1000);
        // Others hold 45 Mbps in the snapshot's epoch: a 5 Mbps cap.
        registry.setTotalMbpsAt(uint64(tp / EPOCH), 55);
        uint256 inEpoch = tp % EPOCH;
        assertGt(inEpoch, 0, "setup: the snapshot is inside an epoch");
        uint256 expected = (10 * BITS_PER_MBIT * (180 days - inEpoch) + 5 * BITS_PER_MBIT * inEpoch) / uint256(180 days);
        assertEq(gov.getVotes(operator, tp), expected);
    }

    /// @notice `voteCapBps` at the snapshot sets the share cap of every epoch
    ///         of the ramp, the epochs before a cut included.
    function test_getVotes_capCutAppliesToEveryEpochOfTheRamp() public {
        TestableDecdnGovernor t = new TestableDecdnGovernor(IOperatorRegistry(address(registry)), timelock);
        vm.warp(BASE + 2);
        registry.setParticipatingSince(operator, FULL_RAMP_SINCE);
        // Others hold 1,000 Mbps up to the half-way point and 10,000 after it.
        _seed(operator, 500, 10_500);
        for (uint64 e = FULL_RAMP_SINCE; e < HALF_RAMP_SINCE; ++e) {
            registry.setTotalMbpsAt(e, 1500);
        }
        t.pushVoteCapBpsForTest(200);
        // At 200 bps the caps are 1,000 / 49 and 10,000 / 49 Mbps.
        uint256 recent = 90 days + 2;
        uint256 expected =
            (uint256(20_408_163) * (180 days - recent) + uint256(204_081_632) * recent) / uint256(180 days);
        assertEq(t.getVotes(operator, BASE + 2), expected);
    }

    /// @notice A run that starts after the snapshot holds no weight at it.
    function test_getVotes_runStartingAfterSnapshotIsZero() public {
        vm.warp(BASE + 2);
        registry.setParticipatingSince(operator, uint64(tp / EPOCH) + 1);
        _seed(operator, 10, 1000);
        assertEq(gov.getVotes(operator, tp), 0);
    }

    function test_quorum_isFourPercentOfNetworkCapacity() public {
        vm.warp(BASE + 2);
        registry.setTotalMbpsAt(_endEpoch(), 1000);
        // 4% of 1000 Mbps = 40 Mbps.
        assertEq(gov.quorum(tp), 40 * BITS_PER_MBIT);
    }

    function test_proposalThreshold_isPointOnePercent() public {
        vm.warp(BASE + 2);
        // proposalThreshold uses clock() - 1 = block.timestamp - 1, and reads
        // the last fully-elapsed epoch of that snapshot.
        registry.setTotalMbpsAt(uint64((block.timestamp - 1) / EPOCH) - 1, 1000);
        assertEq(gov.proposalThreshold(), 1 * BITS_PER_MBIT);
    }

    /// @notice A sybil that only adds total capacity raises quorum: it needs
    ///         declared capacity (a paid bond) to do so, and the added total
    ///         buys it no vote weight unless its own operators participate.
    function test_quorum_sybilCapacityRaisesQuorum() public {
        vm.warp(BASE + 2);
        registry.setParticipatingSince(operator, FULL_RAMP_SINCE);
        _seed(operator, 10, 1000);
        uint256 quorumBefore = gov.quorum(tp);
        assertEq(quorumBefore, 40 * BITS_PER_MBIT);

        // A sybil operator declares 1000 Mbps of its own: the total doubles.
        address sybil = address(0x5B11);
        registry.set(sybil, true, 1000);
        registry.setTotalMbps(2000);

        assertEq(gov.quorum(tp), quorumBefore * 2, "added capacity raises quorum");
        // The sybil has no tenure, so the added capacity alone gives it no weight.
        assertEq(gov.getVotes(sybil, tp), 0);
    }

    /// @notice The total read at a past epoch does not change when capacity is
    ///         added in a later epoch.
    function test_quorum_pastEpochTotalIgnoresLaterCapacity() public {
        vm.warp(BASE + 2);
        uint64 e = _endEpoch();
        registry.setTotalMbpsAt(e, 1000);
        uint256 q = gov.quorum(tp);
        assertEq(q, 40 * BITS_PER_MBIT);

        // Capacity declared from the in-progress epoch on lands in later buckets.
        registry.setTotalMbpsAt(e + 1, 5000);
        registry.setTotalMbpsAt(e + 2, 9000);
        assertEq(gov.quorum(tp), q);

        // A later timepoint reads the later epoch.
        vm.warp(BASE + 2 + EPOCH);
        assertEq(gov.quorum(tp + EPOCH), 200 * BITS_PER_MBIT);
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
        TestableDecdnGovernor t = new TestableDecdnGovernor(IOperatorRegistry(address(registry)), timelock);

        // Half-age operator: a 90-day run under the default 6-month
        // (180-day) ramp = 0.5 multiplier on 10 Mbps = 5 Mbps weight.
        vm.warp(BASE + 2);
        registry.setParticipatingSince(operator, HALF_RAMP_SINCE);
        _seed(operator, 10, 1000);

        uint48 historicalTp = uint48(block.timestamp);
        uint256 historicalWeight = t.getVotes(operator, historicalTp);
        // The snapshot sits 2 s past `BASE`: 90 days + 2 s of the 180-day ramp.
        assertEq(historicalWeight, (10 * BITS_PER_MBIT * (90 days + 2)) / 180 days);
        assertEq(t.ageRampMonthsAt(historicalTp), 6);

        // Warp forward and push a longer age-ramp (12 months: the operator
        // would drop from half ramp to a quarter at 90 days).
        vm.warp(block.timestamp + 30 days);
        t.pushAgeRampMonthsForTest(12);

        assertEq(t.ageRampMonths(), 12);
        assertEq(t.ageRampMonthsAt(historicalTp), 6);

        // Vote weight at the historical timepoint must still see the 6-month
        // ramp, not the new 12-month ramp.
        assertEq(t.getVotes(operator, historicalTp), historicalWeight);
    }

    /// @notice I4 regression — a later `setVoteCapBps` push must NOT shift
    ///         the vote weight read at an earlier `timepoint`. Without the
    ///         Trace208 checkpointing (and `voteCapBpsAt(timepoint)` reads
    ///         in `_shareCap`), a mid-proposal governance change to the
    ///         per-operator cap would retroactively re-anchor every active
    ///         proposal's weights. This test deploys the privileged-push
    ///         subclass so we can stage two distinct cap values at two
    ///         distinct timepoints without the timelock dance.
    function test_voteCapBpsAt_preservesPriorReadAfterLaterPush() public {
        TestableDecdnGovernor t = new TestableDecdnGovernor(IOperatorRegistry(address(registry)), timelock);

        // Stage the operator with substantial capacity at the historical
        // timepoint. Use full ramp so weight = capped capacity directly.
        vm.warp(BASE + 2);
        registry.setParticipatingSince(operator, FULL_RAMP_SINCE);
        _seed(operator, 500, 1000);

        // Capture the historical timepoint and the weight at the seeded
        // cap (1000 bps: others 500 Mbps → cap 55_555_555 bit/s).
        uint48 historicalTp = uint48(block.timestamp);
        uint256 historicalWeight = t.getVotes(operator, historicalTp);
        assertEq(historicalWeight, 55_555_555);
        assertEq(t.voteCapBpsAt(historicalTp), 1000);

        // Warp forward and push a tighter cap (200 bps). Any reader that
        // looked at `voteCapBps()` live would now see 200; the I4 invariant
        // says historical reads MUST stay at 1000.
        vm.warp(block.timestamp + 30 days);
        t.pushVoteCapBpsForTest(200);

        // Latest is 200, but the snapshot read returns the prior 1000.
        assertEq(t.voteCapBps(), 200);
        assertEq(t.voteCapBpsAt(historicalTp), 1000);

        // The weight at the historical timepoint is unchanged: `_shareCap`
        // consults `voteCapBpsAt(tp)`, not `voteCapBps()`.
        assertEq(t.getVotes(operator, historicalTp), historicalWeight);
    }

    /// @notice Capacity above the counted capacity in the in-progress epoch
    ///         (`tp / EPOCH`) changes neither the weight nor the quorum at
    ///         `tp`. The counted capacity and the total come from the last
    ///         fully-elapsed epoch, and the ramp counts at most the counted
    ///         capacity in each epoch. `DecdnGovernorTenureTest` covers less
    ///         capacity in that epoch, and declarations after the snapshot.
    function test_getVotes_raiseInTheSnapshotEpochDoesNotCount() public {
        vm.warp(BASE + 2);
        registry.setParticipatingSince(operator, FULL_RAMP_SINCE);
        _seed(operator, 100, 1000);

        uint256 w0 = gov.getVotes(operator, tp);
        assertEq(w0, 100 * BITS_PER_MBIT); // others 900 → cap exactly 100 Mbps.
        assertEq(gov.quorum(tp), 40 * BITS_PER_MBIT);

        // A raise declared in the epoch before takes effect in this one.
        uint64 currentEpoch = uint64(tp / EPOCH);
        registry.setDeclaredMbpsAtEpoch(operator, currentEpoch, 100_000);
        registry.setTotalMbpsAt(currentEpoch, 1_000_000);

        assertEq(gov.getVotes(operator, tp), w0);
        assertEq(gov.quorum(tp), 40 * BITS_PER_MBIT);
    }

    /// @notice `participatingSince` is read live, so an operator whose run
    ///         ends after a snapshot (a lapse or a deregistration) and starts
    ///         again holds 0 weight at that snapshot: the new run postdates it.
    function test_getVotes_tenureResetAfterSnapshotZeroesWeight() public {
        vm.warp(BASE + 2);
        registry.setParticipatingSince(operator, FULL_RAMP_SINCE);
        _seed(operator, 100, 1000);
        assertEq(gov.getVotes(operator, tp), 100 * BITS_PER_MBIT, "setup: full weight at the snapshot");

        // The run ends.
        vm.warp(BASE + 10);
        registry.setParticipatingSince(operator, 0);
        assertEq(gov.getVotes(operator, tp), 0, "no run, no weight");

        // The operator rejoins: the new run starts at the next epoch, after `tp`.
        vm.warp(BASE + 20);
        registry.setParticipatingSince(operator, uint64((BASE + 20) / EPOCH) + 1);
        assertEq(gov.getVotes(operator, tp), 0, "the new run postdates the snapshot");
    }

    /// @notice Before any epoch has fully elapsed (snapshot inside epoch 0),
    ///         weight, quorum, and threshold all return 0 without underflowing
    ///         the epoch index.
    function test_getVotes_zeroBeforeFirstElapsedEpoch() public {
        // A timepoint strictly inside epoch 0.
        uint256 early = EPOCH - 1;
        registry.setParticipatingSince(operator, 0);
        // Even with capacity seeded in epoch 0, nothing is counted yet.
        _seed(operator, 100, 1000);

        assertEq(gov.getVotes(operator, early), 0);
        assertEq(gov.quorum(early), 0);

        // proposalThreshold reads `clock() - 1`; warp into epoch 0 so the
        // snapshot is still pre-first-elapsed-epoch.
        vm.warp(EPOCH - 1);
        assertEq(gov.proposalThreshold(), 0);
    }

    /// @notice An operator whose capacity exists ONLY in the in-progress epoch
    ///         (none in any elapsed epoch) reads exactly 0 weight and
    ///         contributes 0 to quorum.
    function test_getVotes_inProgressOnlyCapacityReadsZero() public {
        vm.warp(BASE + 2);
        registry.setParticipatingSince(operator, FULL_RAMP_SINCE);

        uint64 currentEpoch = uint64(tp / EPOCH);
        registry.setRegistered(operator, true);
        registry.setParticipatingAt(operator, currentEpoch, true);
        registry.setDeclaredMbpsAtEpoch(operator, currentEpoch, 100);
        registry.setTotalMbpsAt(currentEpoch, 1000);

        assertEq(gov.getVotes(operator, tp), 0);
        assertEq(gov.quorum(tp), 0);
    }

    /// @notice An operator that declares nothing has 0 weight even with a full
    ///         ramp, so the only zeroing cause is the capacity.
    function test_getVotes_zeroDeclaredCapacity_zeroWeight() public {
        vm.warp(BASE + 2);
        registry.setParticipatingSince(operator, FULL_RAMP_SINCE);
        _seed(operator, 0, 1000);
        assertEq(gov.getVotes(operator, tp), 0);
    }
}
