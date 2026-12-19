// SPDX-License-Identifier: MIT
pragma solidity 0.8.28;

import { Governor } from "@openzeppelin/contracts/governance/Governor.sol";
import { GovernorCountingSimple } from "@openzeppelin/contracts/governance/extensions/GovernorCountingSimple.sol";
import { TimelockController } from "@openzeppelin/contracts/governance/TimelockController.sol";
import { IAccessControl } from "@openzeppelin/contracts/access/IAccessControl.sol";
import { Checkpoints } from "@openzeppelin/contracts/utils/structs/Checkpoints.sol";
import { Time } from "@openzeppelin/contracts/utils/types/Time.sol";
import { Math } from "@openzeppelin/contracts/utils/math/Math.sol";
import { SafeCast } from "@openzeppelin/contracts/utils/math/SafeCast.sol";
import { SignatureChecker } from "@openzeppelin/contracts/utils/cryptography/SignatureChecker.sol";
import { Strings } from "@openzeppelin/contracts/utils/Strings.sol";

import { IOperatorRegistry } from "./interfaces/IOperatorRegistry.sol";

/// @title DecdnGovernor
/// @notice Capacity-weighted on-chain governor (ADR 036). An operator's vote
///         weight is the capacity it pays for in the last fully elapsed epoch
///         (`OperatorRegistry.declaredMbpsAtEpoch`), bounded by the
///         `voteCapBps` share cap. Each unit of it ramps over the time the
///         operator paid for it in its current run
///         (`OperatorRegistry.participatingSince`), and each epoch of the ramp
///         counts at most the share cap of that epoch. Quorum and the proposal
///         threshold read the network sum of that capacity. Proposals execute
///         through a `TimelockController`.
/// @dev    `VotingEscrow` and `IVotes`/IERC-5805 are intentionally NOT used:
///         voting weight is derived from the registry's capacity history, not
///         from per-account checkpoint structures. See ADR 036 § Formula.
///
///         Sensitive proposals (ADR 009 § Sensitive proposals) are classified
///         at `propose` from their calls. A proposal is sensitive when any
///         call targets the Timelock, targets this Governor, calls
///         `setFeeRecipient`, or calls `grantRole`, `revokeRole` or
///         `renounceRole` on any target. A lower `voteCapBps` lowers every
///         capped vote but not the quorum, so a cut is sensitive: only voters
///         who can still pass a sensitive proposal can make one. It passes only
///         with `for ≥ 2/3 × (for + against + abstain)` and `for ≥ 20%` of the
///         network capacity sum, and the Timelock holds it for at least
///         7 days. `relay` reverts and the Governor has no timelock setter, so
///         no ordinary proposal reaches the Timelock through the Governor.
///
///         Vote delegation (ADR 009, Governor Bravo pattern) is a
///         lightweight registry layered on top: an operator names a `delegatee`
///         (via a direct `delegate` call or an EIP-712 signed `delegateBySig`),
///         and that delegatee may then cast the operator's vote through
///         `castVoteByDelegate`. Only the vote-casting right moves: the
///         deposit, NodeId binding and declared capacity all stay on the
///         operator, and the vote is tallied under (and `hasVoted`-guarded by)
///         the operator's own address, so `_getVotes` and the per-operator cap
///         are untouched.
contract DecdnGovernor is Governor, GovernorCountingSimple {
    using Checkpoints for Checkpoints.Trace208;
    using SafeCast for uint256;

    // -----------------------------------------------------------------
    // Vote-source wiring (ADR 036)
    // -----------------------------------------------------------------

    IOperatorRegistry public immutable operatorRegistry;

    /// @dev The Timelock every proposal executes through. Immutable.
    TimelockController private immutable _timelock;

    // -----------------------------------------------------------------
    // Fixed governance schedule (ADR 009 / ADR 016 § Tunable Economics)
    // -----------------------------------------------------------------

    uint256 private constant VOTING_DELAY = 1 days;
    uint256 private constant VOTING_PERIOD = 7 days;
    uint256 private constant QUORUM_NUMERATOR = 4;
    uint256 private constant SENSITIVE_QUORUM_NUMERATOR = 20;
    uint256 private constant QUORUM_DENOMINATOR = 100;
    uint256 private constant PROPOSAL_THRESHOLD_NUMERATOR = 1;
    uint256 private constant PROPOSAL_THRESHOLD_DENOMINATOR = 1000;

    /// @notice The shortest Timelock delay of a sensitive proposal.
    uint256 public constant SENSITIVE_DELAY = 7 days;

    // -----------------------------------------------------------------
    // Governable parameters (ADR 036 § Governable parameters with safety bounds)
    // -----------------------------------------------------------------
    //
    // Checkpointed via OZ `Trace208` so a setter change cannot shift vote
    // weights or quorum mid-vote for in-flight proposals. Each setter pushes
    // the new value at `clock()`; `_getVotes`/`quorum`/`proposalThreshold`
    // read at the proposal's snapshot timepoint via `upperLookupRecent`.

    Checkpoints.Trace208 internal _voteCapBpsHistory;
    Checkpoints.Trace208 internal _ageRampMonthsHistory;

    /// @dev Per-operator vote-weight share cap, in bps. Bounded to 1–10%. The
    ///      cap launches at the 10% ceiling and only ever decreases (see
    ///      `setVoteCapBps`).
    uint256 internal constant VOTE_CAP_BPS_FLOOR = 100;
    uint256 internal constant VOTE_CAP_BPS_CEILING = 1000;
    uint256 internal constant AGE_RAMP_MONTHS_FLOOR = 1;
    uint256 internal constant AGE_RAMP_MONTHS_CEILING = 24;
    uint256 internal constant SECONDS_PER_MONTH = 30 days;
    uint256 internal constant BPS_DENOMINATOR = 10_000;
    /// @dev `TimelockController.PROPOSER_ROLE`.
    bytes32 internal constant PROPOSER_ROLE = keccak256("PROPOSER_ROLE");

    /// @dev Selector that makes a proposal sensitive on any target.
    bytes4 internal constant SET_FEE_RECIPIENT = bytes4(keccak256("setFeeRecipient(address)"));

    /// @dev Mbps → bit/s. Weights are in bit/s so the 0.1% threshold keeps
    ///      its precision at small totals.
    uint256 internal constant BITS_PER_MBIT = 1_000_000;

    /// @dev Proposals classified sensitive at `propose`.
    mapping(uint256 proposalId => bool) private _sensitive;
    /// @dev The Timelock operation id of each queued proposal.
    mapping(uint256 proposalId => bytes32) private _timelockIds;

    // -----------------------------------------------------------------
    // Errors / Events
    // -----------------------------------------------------------------

    error ZeroOperatorRegistry();
    error ZeroTimelock();
    /// @notice `propose` before this Governor holds the timelock's `PROPOSER_ROLE`.
    error GovernorNotProposer();
    /// @notice `propose` with a description that does not end with
    ///         `#proposer=` and a well-formed `0x` address (ADR 009).
    error ProposerSuffixMissing();
    error ParamOutOfBounds(uint256 value, uint256 floor, uint256 ceiling);
    /// @notice `setVoteCapBps` rejects any value that does not strictly
    ///         decrease the current cap. The cap is decrease-only.
    error VoteCapNotDecreasing(uint256 newValue, uint256 current);
    /// @notice `relay` is disabled.
    error RelayDisabled();

    event VoteCapBpsUpdated(uint256 oldValue, uint256 newValue);
    event AgeRampMonthsUpdated(uint256 oldValue, uint256 newValue);
    /// @notice `proposalId` was classified sensitive at `propose`.
    event SensitiveProposal(uint256 indexed proposalId);

    // -----------------------------------------------------------------
    // Constructor
    // -----------------------------------------------------------------

    constructor(IOperatorRegistry operatorRegistry_, TimelockController timelock_) Governor("DecdnGovernor") {
        if (address(operatorRegistry_) == address(0)) revert ZeroOperatorRegistry();
        if (address(timelock_) == address(0)) revert ZeroTimelock();
        operatorRegistry = operatorRegistry_;
        _timelock = timelock_;
        // slither-disable-start unused-return
        _voteCapBpsHistory.push(clock(), VOTE_CAP_BPS_CEILING.toUint208());
        _ageRampMonthsHistory.push(clock(), 6);
        // slither-disable-end unused-return
    }

    // -----------------------------------------------------------------
    // Governable-parameter getters (current value + snapshot reads)
    // -----------------------------------------------------------------

    function voteCapBps() public view returns (uint256) {
        return _voteCapBpsHistory.latest();
    }

    function voteCapBpsAt(uint48 timepoint) public view returns (uint256) {
        return _voteCapBpsHistory.upperLookupRecent(timepoint);
    }

    function ageRampMonths() public view returns (uint256) {
        return _ageRampMonthsHistory.latest();
    }

    function ageRampMonthsAt(uint48 timepoint) public view returns (uint256) {
        return _ageRampMonthsHistory.upperLookupRecent(timepoint);
    }

    // -----------------------------------------------------------------
    // Clock — ERC-6372 timestamp mode (aligned with registry epochs)
    // -----------------------------------------------------------------

    function clock() public view override returns (uint48) {
        return Time.timestamp();
    }

    // solhint-disable-next-line func-name-mixedcase
    function CLOCK_MODE() public pure override returns (string memory) {
        return "mode=timestamp";
    }

    // -----------------------------------------------------------------
    // Fixed voting schedule (ADR 009)
    // -----------------------------------------------------------------

    function votingDelay() public pure override returns (uint256) {
        return VOTING_DELAY;
    }

    function votingPeriod() public pure override returns (uint256) {
        return VOTING_PERIOD;
    }

    // -----------------------------------------------------------------
    // Vote source + quorum/threshold (ADR 036 § Formula)
    // -----------------------------------------------------------------

    /// @notice Quorum = 4% of the network capacity sum at the last
    ///         fully-elapsed epoch, in votes for and abstain. A sensitive
    ///         proposal instead needs votes for of 20% of the same total. Both
    ///         read a past epoch, so the read is immutable at the snapshot.
    function quorum(uint256 timepoint) public view override returns (uint256) {
        return (_windowTotal(timepoint) * QUORUM_NUMERATOR) / QUORUM_DENOMINATOR;
    }

    /// @notice Proposal threshold = 0.1% of the network capacity sum at `clock() - 1`.
    function proposalThreshold() public view override returns (uint256) {
        return (_windowTotal(uint256(clock()) - 1) * PROPOSAL_THRESHOLD_NUMERATOR) / PROPOSAL_THRESHOLD_DENOMINATOR;
    }

    /// @notice True when `proposalId` was classified sensitive at `propose`.
    function isSensitive(uint256 proposalId) external view returns (bool) {
        return _sensitive[proposalId];
    }

    /// @dev Network capacity, in bit/s, at the last fully-elapsed epoch as of
    ///      `timepoint`; 0 before any epoch elapsed.
    function _windowTotal(uint256 timepoint) private view returns (uint256) {
        (uint64 endEpoch, bool hasElapsed) = _endEpoch(timepoint);
        if (!hasElapsed) return 0;
        return operatorRegistry.totalDeclaredMbpsAtEpoch(endEpoch) * BITS_PER_MBIT;
    }

    /// @dev A sensitive proposal needs votes for of 20% of the network
    ///      capacity; an ordinary one, for and abstain of 4%.
    function _quorumReached(uint256 proposalId)
        internal
        view
        override(Governor, GovernorCountingSimple)
        returns (bool)
    {
        if (!_sensitive[proposalId]) return super._quorumReached(proposalId);
        (, uint256 forVotes,) = proposalVotes(proposalId);
        uint256 total = _windowTotal(proposalSnapshot(proposalId));
        return forVotes >= (total * SENSITIVE_QUORUM_NUMERATOR) / QUORUM_DENOMINATOR;
    }

    /// @dev A sensitive proposal needs `for ≥ 2/3 × (for + against + abstain)`
    ///      and at least one vote for; an ordinary one, `for > against`.
    function _voteSucceeded(uint256 proposalId)
        internal
        view
        override(Governor, GovernorCountingSimple)
        returns (bool)
    {
        if (!_sensitive[proposalId]) return super._voteSucceeded(proposalId);
        (uint256 againstVotes, uint256 forVotes, uint256 abstainVotes) = proposalVotes(proposalId);
        return forVotes != 0 && forVotes * 3 >= (forVotes + againstVotes + abstainVotes) * 2;
    }

    /// @dev ADR 036 § Formula. `capped` is `min(declaredMbpsAtEpoch(e),
    ///      voteCapBps × others / (10_000 − voteCapBps))` in bit/s, for `e` the
    ///      last fully-elapsed epoch and `others` the network capacity sum
    ///      minus the operator's own. The weight is `capped`, ramped by
    ///      `_rampedCapacity`, which applies the share cap of each epoch to
    ///      the capacity that epoch counts. It is 0 unless the operator
    ///      participates in `e` and still holds that run.
    function _getVotes(
        address account,
        uint256 timepoint,
        bytes memory /*params*/
    )
        internal
        view
        override
        returns (uint256)
    {
        uint256 capped = _cappedCapacity(account, timepoint);
        if (capped == 0) return 0;
        uint256 since = operatorRegistry.participatingSince(account);
        if (since == 0) return 0;
        return _rampedCapacity(account, capped, since, timepoint);
    }

    function _cappedCapacity(address account, uint256 timepoint) internal view returns (uint256) {
        (uint64 endEpoch, bool hasElapsed) = _endEpoch(timepoint);
        if (!hasElapsed) return 0;
        if (!operatorRegistry.isParticipating(account, endEpoch)) return 0;
        uint256 own = operatorRegistry.declaredMbpsAtEpoch(account, endEpoch) * BITS_PER_MBIT;
        uint256 cap = _shareCap(own, _windowTotal(timepoint), voteCapBpsAt(timepoint.toUint48()));
        return own < cap ? own : cap;
    }

    /// @dev Per-address share cap (ADR 036) for one epoch, from the address's
    ///      own capacity and the network total in that epoch. The cap is sized
    ///      from the OTHER addresses' capacity, so an address's own capacity
    ///      never raises its own cap: at the cap its capacity is exactly
    ///      `capBps` of (others + cap).
    function _shareCap(uint256 own, uint256 total, uint256 capBps) internal pure returns (uint256) {
        uint256 others = total > own ? total - own : 0;
        return (others * capBps) / (BPS_DENOMINATOR - capBps);
    }

    /// @dev Last fully-elapsed epoch as of `timepoint`. `hasElapsed = false`
    ///      when no epoch has completed yet. Reading only an elapsed epoch
    ///      makes the capacity read immutable at the proposal snapshot, since
    ///      the registry writes capacity from the next epoch on.
    function _endEpoch(uint256 timepoint) private view returns (uint64 endEpoch, bool hasElapsed) {
        uint64 cur = uint64(timepoint / operatorRegistry.epochLength());
        if (cur == 0) return (0, false);
        return (cur - 1, true);
    }

    /// @dev The time average of `min(declaredMbpsAtEpoch, capped, shareCap)`,
    ///      in bit/s, with the share cap of each epoch, over the ramp window:
    ///      the `ageRampMonths × SECONDS_PER_MONTH` before `timepoint`. Time
    ///      before `since`, the first epoch of the operator's run, counts as 0.
    ///      While the share cap of every epoch is at least `capped`, constant
    ///      capacity thus ramps linearly from the start of the run, and added
    ///      capacity ramps from the epoch the operator first pays for it.
    ///      Counting at most `capped` in each epoch means one epoch of larger
    ///      capacity cannot shorten the ramp.
    ///      Applying each epoch's own share cap means capacity on another
    ///      address lifts the count only in the epochs that hold it.
    ///
    ///      Reads the registry twice per epoch of the window, at most 104
    ///      epochs at `AGE_RAMP_MONTHS_CEILING`. Every epoch read has begun by
    ///      `timepoint`, so its capacity is final.
    function _rampedCapacity(address account, uint256 capped, uint256 since, uint256 timepoint)
        private
        view
        returns (uint256)
    {
        uint256 epochLength = operatorRegistry.epochLength();
        uint256 horizon = ageRampMonthsAt(timepoint.toUint48()) * SECONDS_PER_MONTH;
        uint256 from = since * epochLength;
        if (timepoint > from + horizon) from = timepoint - horizon;
        uint256 capBps = voteCapBpsAt(timepoint.toUint48());
        return _paidCapacitySeconds(account, capped, capBps, from, timepoint, epochLength) / horizon;
    }

    /// @dev `min(declaredMbpsAtEpoch, capped, shareCap)` in bit/s, with the
    ///      share cap of each epoch at `capBps`, summed over the seconds in
    ///      `[from, to)`; 0 when that range is empty. Walks back from `to`,
    ///      one epoch, or the part of it in the range, per step.
    function _paidCapacitySeconds(
        address account,
        uint256 capped,
        uint256 capBps,
        uint256 from,
        uint256 to,
        uint256 epochLength
    ) private view returns (uint256 sum) {
        while (to > from) {
            uint256 epoch = (to - 1) / epochLength;
            // The division rounds down to the epoch, so this is its first second.
            // slither-disable-next-line divide-before-multiply
            uint256 begin = epoch * epochLength; // forge-lint: disable-line(divide-before-multiply)
            if (begin < from) begin = from;
            uint256 paid = operatorRegistry.declaredMbpsAtEpoch(account, uint64(epoch)) * BITS_PER_MBIT;
            uint256 total = operatorRegistry.totalDeclaredMbpsAtEpoch(uint64(epoch)) * BITS_PER_MBIT;
            uint256 counted = Math.min(Math.min(paid, capped), _shareCap(paid, total, capBps));
            sum += counted * (to - begin);
            to = begin;
        }
    }

    // -----------------------------------------------------------------
    // Governance-tunable parameters
    // -----------------------------------------------------------------

    /// @notice Lower the per-operator vote cap in bps. Must be called through
    ///         the timelock. The cap is decrease-only, down to the 1% floor.
    ///         The new value is checkpointed at `clock()`; in-flight proposals
    ///         whose snapshot is earlier read the prior value. A proposal that
    ///         calls it is sensitive, like every call to this Governor.
    function setVoteCapBps(uint256 newValue) external onlyGovernance {
        if (newValue < VOTE_CAP_BPS_FLOOR) {
            revert ParamOutOfBounds({ value: newValue, floor: VOTE_CAP_BPS_FLOOR, ceiling: VOTE_CAP_BPS_CEILING });
        }
        uint256 old = voteCapBps();
        if (newValue >= old) revert VoteCapNotDecreasing(newValue, old);
        // slither-disable-next-line unused-return
        _voteCapBpsHistory.push(clock(), newValue.toUint208());
        emit VoteCapBpsUpdated(old, newValue);
    }

    function setAgeRampMonths(uint256 newValue) external onlyGovernance {
        if (newValue < AGE_RAMP_MONTHS_FLOOR || newValue > AGE_RAMP_MONTHS_CEILING) {
            revert ParamOutOfBounds(newValue, AGE_RAMP_MONTHS_FLOOR, AGE_RAMP_MONTHS_CEILING);
        }
        uint256 old = ageRampMonths();
        // slither-disable-next-line unused-return
        _ageRampMonthsHistory.push(clock(), newValue.toUint208());
        emit AgeRampMonthsUpdated(old, newValue);
    }

    /// @notice Disabled. A proposal acts through the Timelock only.
    function relay(address, uint256, bytes calldata) public payable override onlyGovernance {
        revert RelayDisabled();
    }

    // -----------------------------------------------------------------
    // Vote delegation (ADR 009 — Governor Bravo pattern)
    // -----------------------------------------------------------------
    //
    // An operator (the delegator) authorises a `delegatee` to cast the
    // operator's vote. The delegatee calls `castVoteByDelegate`, which routes
    // through OZ's `_castVote(proposalId, operator, …)` so the weight, the
    // `VoteCast` event, and the `hasVoted` flag are all attributed to the
    // operator. That single guard makes each operator's weight cast at most
    // once per proposal, so the delegation link is read live.

    /// @dev EIP-712 type hash for a signed delegation.
    bytes32 public constant DELEGATION_TYPEHASH =
        keccak256("Delegation(address delegator,address delegatee,uint256 nonce,uint256 expiry)");

    /// @dev operator ⇒ the address currently authorised to cast its vote.
    mapping(address => address) private _delegatee;

    /// @dev Replay-protection nonce for `delegateBySig`, separate from the
    ///      ballot nonces OZ's `Nonces` tracks for `castVoteBySig`.
    mapping(address => uint256) private _delegationNonces;

    event DelegateChanged(address indexed delegator, address indexed fromDelegatee, address indexed toDelegatee);

    error NotDelegatee(address delegator, address caller);
    error DelegationSignatureExpired(uint256 expiry);
    error InvalidDelegationSignature(address delegator);
    error InvalidDelegationNonce(address delegator, uint256 expected, uint256 provided);

    /// @notice The address currently authorised to cast `operator`'s vote, or
    ///         `address(0)` if the operator has not delegated.
    function delegates(address operator) external view returns (address) {
        return _delegatee[operator];
    }

    /// @notice Next unused `delegateBySig` nonce for `operator`.
    function delegationNonces(address operator) external view returns (uint256) {
        return _delegationNonces[operator];
    }

    /// @notice Delegate the caller's vote-casting right to `delegatee`. Pass
    ///         `address(0)` to revoke. Consumes the caller's
    ///         `delegationNonces` value, so an unredeemed `delegateBySig`
    ///         cannot later replace it.
    function delegate(address delegatee) external {
        address operator = _msgSender();
        _delegationNonces[operator] += 1;
        _delegate(operator, delegatee);
    }

    /// @notice Delegate `delegator`'s vote-casting right to `delegatee` from an
    ///         EIP-712 signature (EOA or EIP-1271). `nonce` must equal the
    ///         delegator's current `delegationNonces` value and is consumed.
    function delegateBySig(
        address delegator,
        address delegatee,
        uint256 nonce,
        uint256 expiry,
        bytes calldata signature
    ) external {
        // forge-lint: disable-next-line(block-timestamp)
        if (block.timestamp > expiry) revert DelegationSignatureExpired(expiry);
        // Validate the nonce before the signature so a stale nonce fails fast,
        // without paying for a potential EIP-1271 staticcall.
        uint256 expected = _delegationNonces[delegator];
        if (nonce != expected) revert InvalidDelegationNonce(delegator, expected, nonce);
        bytes32 digest =
            _hashTypedDataV4(keccak256(abi.encode(DELEGATION_TYPEHASH, delegator, delegatee, nonce, expiry)));
        if (!SignatureChecker.isValidSignatureNow(delegator, digest, signature)) {
            revert InvalidDelegationSignature(delegator);
        }
        _delegationNonces[delegator] = expected + 1;
        _delegate(delegator, delegatee);
    }

    /// @notice Cast `delegator`'s vote. Caller must be `delegator`'s current
    ///         delegatee.
    function castVoteByDelegate(uint256 proposalId, address delegator, uint8 support) external returns (uint256) {
        _requireDelegatee(delegator, _msgSender());
        return _castVote(proposalId, delegator, support, "");
    }

    /// @notice `castVoteByDelegate` with a human-readable reason.
    function castVoteByDelegateWithReason(uint256 proposalId, address delegator, uint8 support, string calldata reason)
        external
        returns (uint256)
    {
        _requireDelegatee(delegator, _msgSender());
        return _castVote(proposalId, delegator, support, reason);
    }

    /// @notice Cast the votes of several operators that have all delegated to
    ///         the caller, in one transaction. A delegator that already voted
    ///         is skipped and adds nothing to `totalWeight`, so one direct vote
    ///         cannot revert the batch. A batch in which every delegator
    ///         already voted succeeds, returns 0 and casts nothing.
    ///         `totalWeight` does not say whose votes were cast, and a
    ///         delegator with no weight adds 0, so a caller reads the
    ///         `VoteCast` events to learn whose votes the batch cast. A
    ///         delegator that has not delegated to the caller reverts the whole
    ///         batch.
    function castVotesByDelegate(uint256 proposalId, address[] calldata delegators, uint8 support)
        external
        returns (uint256 totalWeight)
    {
        address caller = _msgSender();
        for (uint256 i = 0; i < delegators.length; ++i) {
            _requireDelegatee(delegators[i], caller);
            if (hasVoted(proposalId, delegators[i])) continue;
            totalWeight += _castVote(proposalId, delegators[i], support, "");
        }
    }

    function _delegate(address delegator, address delegatee) private {
        address from = _delegatee[delegator];
        _delegatee[delegator] = delegatee;
        emit DelegateChanged(delegator, from, delegatee);
    }

    function _requireDelegatee(address delegator, address caller) private view {
        if (_delegatee[delegator] != caller) revert NotDelegatee(delegator, caller);
    }

    // -----------------------------------------------------------------
    // Proposals
    // -----------------------------------------------------------------

    /// @notice Proposals open only once this Governor holds the timelock's
    ///         `PROPOSER_ROLE` (ADR 009 bootstrap-multisig phase). The
    ///         description must end with `#proposer=<address>`, else
    ///         `ProposerSuffixMissing`. The Governor base reverts
    ///         `GovernorRestrictedProposer` when that address is not the
    ///         caller. The proposal id hashes the description, so it binds
    ///         the proposer: another address cannot propose the same id
    ///         first and then cancel it. That cancel would block the proposal
    ///         for good, because a canceled id cannot be proposed again. The
    ///         proposal is classified sensitive or ordinary here.
    function propose(
        address[] memory targets,
        uint256[] memory values,
        bytes[] memory calldatas,
        string memory description
    ) public override returns (uint256 proposalId) {
        if (!_timelock.hasRole(PROPOSER_ROLE, address(this))) revert GovernorNotProposer();
        if (!_hasProposerSuffix(description)) revert ProposerSuffixMissing();
        proposalId = super.propose(targets, values, calldatas, description);
        if (_isSensitive(targets, calldatas)) {
            _sensitive[proposalId] = true;
            emit SensitiveProposal(proposalId);
        }
    }

    /// @dev True when `description` ends with `#proposer=` and a 42-character
    ///      `0x` address. The address is not compared to the caller here:
    ///      `Governor._isValidDescriptionForProposer` does that.
    function _hasProposerSuffix(string memory description) internal pure returns (bool) {
        bytes memory raw = bytes(description);
        uint256 length = raw.length;
        if (length < 52) return false;
        bytes10 marker;
        // slither-disable-next-line assembly
        assembly ("memory-safe") {
            marker := mload(add(add(raw, 32), sub(length, 52)))
        }
        if (marker != bytes10("#proposer=")) return false;
        // slither-disable-next-line unused-return
        (bool parsed,) = Strings.tryParseAddress(description, length - 42, length);
        return parsed;
    }

    /// @dev True when any call changes the fee recipient or who may act on the
    ///      protocol (ADR 009 § Sensitive proposals).
    function _isSensitive(address[] memory targets, bytes[] memory calldatas) private view returns (bool) {
        for (uint256 i = 0; i < targets.length; ++i) {
            address target = targets[i];
            bytes memory data = calldatas[i];
            bytes4 selector;
            // slither-disable-next-line assembly
            assembly ("memory-safe") {
                if gt(mload(data), 3) { selector := mload(add(data, 32)) }
            }
            if (target == address(_timelock)) return true;
            if (target == address(this)) return true;
            if (selector == SET_FEE_RECIPIENT) return true;
            if (
                selector == IAccessControl.grantRole.selector || selector == IAccessControl.revokeRole.selector
                    || selector == IAccessControl.renounceRole.selector
            ) return true;
        }
        return false;
    }

    // -----------------------------------------------------------------
    // Timelock plumbing
    // -----------------------------------------------------------------

    /// @notice The Timelock every proposal executes through.
    function timelock() public view returns (address) {
        return address(_timelock);
    }

    /// @dev A queued proposal follows its Timelock operation: pending stays
    ///      Queued, done reads Executed, and anything else (a cancellation in
    ///      the Timelock) reads Canceled.
    function state(uint256 proposalId) public view override returns (ProposalState) {
        ProposalState current = super.state(proposalId);
        if (current != ProposalState.Queued) return current;
        bytes32 queueId = _timelockIds[proposalId];
        if (_timelock.isOperationPending(queueId)) return ProposalState.Queued;
        if (_timelock.isOperationDone(queueId)) return ProposalState.Executed;
        return ProposalState.Canceled;
    }

    function proposalNeedsQueuing(uint256) public pure override returns (bool) {
        return true;
    }

    /// @dev Schedules the batch with the Timelock's minimum delay, or
    ///      `SENSITIVE_DELAY` for a sensitive proposal when that is longer.
    function _queueOperations(
        uint256 proposalId,
        address[] memory targets,
        uint256[] memory values,
        bytes[] memory calldatas,
        bytes32 descriptionHash
    ) internal override returns (uint48) {
        uint256 delay = _timelock.getMinDelay();
        if (_sensitive[proposalId] && delay < SENSITIVE_DELAY) delay = SENSITIVE_DELAY;
        bytes32 salt = _timelockSalt(descriptionHash);
        _timelockIds[proposalId] = _timelock.hashOperationBatch(targets, values, calldatas, 0, salt);
        _timelock.scheduleBatch(targets, values, calldatas, 0, salt, delay);
        return SafeCast.toUint48(block.timestamp + delay);
    }

    function _executeOperations(
        uint256 proposalId,
        address[] memory targets,
        uint256[] memory values,
        bytes[] memory calldatas,
        bytes32 descriptionHash
    ) internal override {
        _timelock.executeBatch{ value: msg.value }(targets, values, calldatas, 0, _timelockSalt(descriptionHash));
        delete _timelockIds[proposalId];
    }

    // slither-disable-next-line reentrancy-no-eth
    function _cancel(
        address[] memory targets,
        uint256[] memory values,
        bytes[] memory calldatas,
        bytes32 descriptionHash
    ) internal override returns (uint256 proposalId) {
        proposalId = super._cancel(targets, values, calldatas, descriptionHash);
        bytes32 queueId = _timelockIds[proposalId];
        if (queueId != 0) {
            _timelock.cancel(queueId);
            delete _timelockIds[proposalId];
        }
    }

    function _executor() internal view override returns (address) {
        return address(_timelock);
    }

    /// @dev The Timelock operation salt, keyed by this Governor so Governors
    ///      sharing a Timelock never collide.
    function _timelockSalt(bytes32 descriptionHash) private view returns (bytes32) {
        return bytes20(address(this)) ^ descriptionHash;
    }
}
