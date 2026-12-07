// SPDX-License-Identifier: MIT
pragma solidity 0.8.28;

import { Governor } from "@openzeppelin/contracts/governance/Governor.sol";
import { GovernorCountingSimple } from "@openzeppelin/contracts/governance/extensions/GovernorCountingSimple.sol";
import { TimelockController } from "@openzeppelin/contracts/governance/TimelockController.sol";
import { IAccessControl } from "@openzeppelin/contracts/access/IAccessControl.sol";
import { Checkpoints } from "@openzeppelin/contracts/utils/structs/Checkpoints.sol";
import { Time } from "@openzeppelin/contracts/utils/types/Time.sol";
import { SafeCast } from "@openzeppelin/contracts/utils/math/SafeCast.sol";
import { SignatureChecker } from "@openzeppelin/contracts/utils/cryptography/SignatureChecker.sol";

import { IOperatorRegistry } from "./interfaces/IOperatorRegistry.sol";
import { IFeeRouter } from "./interfaces/IFeeRouter.sol";

/// @title DecdnGovernor
/// @notice Served-bytes-weighted on-chain governor (ADR 036). Vote weight is
///         derived from `FeeRouter.bytesPerEpoch` summed across epochs, with each
///         epoch's bytes capped at the operator's paid capacity
///         (`OperatorRegistry.declaredMbpsAtEpoch` × `epochLength` × 125_000),
///         then bounded by the `voteCapBps` share cap and scaled by a tenure
///         ramp from `OperatorRegistry.participatingSince`. Proposals execute
///         through a `TimelockController`.
/// @dev    `VotingEscrow` and `IVotes`/IERC-5805 are intentionally NOT used:
///         voting weight is derived from `FeeRouter` epoch accounting, not
///         from per-account checkpoint structures. See ADR 036 § Formula.
///
///         Sensitive proposals (ADR 009 § Sensitive proposals) are classified
///         at `propose` from their calls. A proposal is sensitive when any
///         call targets the Timelock, targets this Governor (except
///         `setVoteCapBps`), calls `setFeeRecipient`, calls `grantRole`,
///         `revokeRole` or `renounceRole` on any target (except for
///         `VETTER_ROLE`, which only the vetting policy holds), or calls
///         `registerRegionalBody` or `deregisterRegionalBody`. It passes only
///         with `for ≥ 2/3 × (for + against + abstain)` and `for ≥ 20%` of the
///         window's credited bytes, and the Timelock holds it for at least
///         7 days. `relay` reverts and the Governor has no timelock setter, so
///         no ordinary proposal reaches the Timelock through the Governor.
///
///         Vote delegation (ADR 009 / ADR 026, Governor Bravo pattern) is a
///         lightweight registry layered on top: an operator names a `delegatee`
///         (via a direct `delegate` call or an EIP-712 signed `delegateBySig`),
///         and that delegatee may then cast the operator's vote through
///         `castVoteByDelegate`. Only the vote-casting right moves: the
///         deposit, NodeId binding, and served-bytes accrual all stay on the
///         operator, and the vote is tallied under (and `hasVoted`-guarded by)
///         the operator's own address, so `_getVotes` and the per-operator cap
///         are untouched.
contract DecdnGovernor is Governor, GovernorCountingSimple {
    using Checkpoints for Checkpoints.Trace208;
    using SafeCast for uint256;

    // -----------------------------------------------------------------
    // Vote-source wiring (ADR 036)
    // -----------------------------------------------------------------

    IFeeRouter public immutable feeRouter;
    IOperatorRegistry public immutable operatorRegistry;

    /// @dev The Timelock every proposal executes through. Immutable.
    TimelockController private immutable _timelock;

    // -----------------------------------------------------------------
    // Fixed governance schedule (ADR 009 / ADR 026)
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
    /// @dev `ManualVettingPolicy.VETTER_ROLE`.
    bytes32 internal constant VETTER_ROLE = keccak256("VETTER_ROLE");
    uint256 internal constant RAMP_SCALE = 1e18;

    /// @dev Selectors that make a proposal sensitive on any target.
    bytes4 internal constant SET_FEE_RECIPIENT = bytes4(keccak256("setFeeRecipient(address)"));
    bytes4 internal constant REGISTER_REGIONAL_BODY = bytes4(keccak256("registerRegionalBody(bytes32,address)"));
    bytes4 internal constant DEREGISTER_REGIONAL_BODY = bytes4(keccak256("deregisterRegionalBody(bytes32)"));

    /// @dev Mbps (megabits/s) → bytes/s: `1e6 / 8`. Exact.
    uint256 internal constant BYTES_PER_MBIT_SECOND = 125_000;

    /// @dev Loop bound for the vote window. MUST equal
    ///      `FeeRouter.WINDOW_EPOCHS_CEILING`.
    uint64 internal constant MAX_WINDOW_EPOCHS = 26;

    /// @dev Proposals classified sensitive at `propose`.
    mapping(uint256 proposalId => bool) private _sensitive;
    /// @dev The Timelock operation id of each queued proposal.
    mapping(uint256 proposalId => bytes32) private _timelockIds;

    // -----------------------------------------------------------------
    // Errors / Events
    // -----------------------------------------------------------------

    error ZeroFeeRouter();
    error ZeroOperatorRegistry();
    error ZeroTimelock();
    /// @notice `propose` before this Governor holds the timelock's `PROPOSER_ROLE`.
    error GovernorNotProposer();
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

    constructor(IFeeRouter feeRouter_, IOperatorRegistry operatorRegistry_, TimelockController timelock_)
        Governor("DecdnGovernor")
    {
        if (address(feeRouter_) == address(0)) revert ZeroFeeRouter();
        if (address(operatorRegistry_) == address(0)) revert ZeroOperatorRegistry();
        if (address(timelock_) == address(0)) revert ZeroTimelock();
        feeRouter = feeRouter_;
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
    // Clock — ERC-6372 timestamp mode (aligned with FeeRouter epochs)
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

    /// @notice Quorum = 4% of `totalBytesInWindow(endEpoch, windowEpochs)`, in
    ///         votes for and abstain. A sensitive proposal instead needs votes
    ///         for of 20% of the same total. The window ends at the last
    ///         fully-elapsed epoch, so the read is immutable at the snapshot.
    function quorum(uint256 timepoint) public view override returns (uint256) {
        return (_windowTotal(timepoint) * QUORUM_NUMERATOR) / QUORUM_DENOMINATOR;
    }

    /// @notice Proposal threshold = 0.1% of `totalBytesInWindow` at `clock() - 1`.
    function proposalThreshold() public view override returns (uint256) {
        return (_windowTotal(uint256(clock()) - 1) * PROPOSAL_THRESHOLD_NUMERATOR) / PROPOSAL_THRESHOLD_DENOMINATOR;
    }

    /// @notice True when `proposalId` was classified sensitive at `propose`.
    function isSensitive(uint256 proposalId) external view returns (bool) {
        return _sensitive[proposalId];
    }

    /// @dev Network credited bytes over the window ending at the last
    ///      fully-elapsed epoch as of `timepoint`; 0 before any epoch elapsed.
    function _windowTotal(uint256 timepoint) private view returns (uint256) {
        (uint64 endEpoch, bool hasElapsed) = _endEpoch(timepoint);
        if (!hasElapsed) return 0;
        uint64 n = feeRouter.windowEpochsAt(timepoint.toUint48());
        return feeRouter.totalBytesInWindow(endEpoch, n);
    }

    /// @dev A sensitive proposal needs votes for of 20% of the window's
    ///      credited bytes; an ordinary one, for and abstain of 4%.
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

    /// @dev ADR 036 § Formula. Returns `min(Σ_e min(bytesPerEpoch(e),
    ///      declaredMbpsAtEpoch(e) × epochLength × 125_000), voteCapBps ×
    ///      others / (10_000 − voteCapBps)) × age_ramp / 1e18`, where `others`
    ///      is the window total less the operator's own bytes (`_shareCap`).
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
        uint256 capped = _cappedServed(account, timepoint);
        if (capped == 0) return 0;
        uint256 start = uint256(operatorRegistry.participatingSince(account)) * feeRouter.epochLength();
        uint256 ramp = _ageRampScaled(start, timepoint, ageRampMonthsAt(timepoint.toUint48()));
        return (capped * ramp) / RAMP_SCALE;
    }

    function _cappedServed(address account, uint256 timepoint) internal view returns (uint256) {
        (uint64 endEpoch, bool hasElapsed) = _endEpoch(timepoint);
        if (!hasElapsed) return 0;
        uint64 n = feeRouter.windowEpochsAt(timepoint.toUint48());
        if (n == 0) return 0;
        if (n > MAX_WINDOW_EPOCHS) n = MAX_WINDOW_EPOCHS;
        uint64 startEpoch = endEpoch + 1 > n ? endEpoch + 1 - n : 0;
        uint256 epochSeconds = feeRouter.epochLength();

        uint256 served = 0;
        for (uint64 e = startEpoch; e <= endEpoch; e++) {
            uint256 epochBytes = feeRouter.bytesPerEpoch(account, e);
            // Max bytes the paid capacity of epoch `e` could deliver. Declared
            // capacity caps delivery-based weight; it never grants it.
            uint256 epochCap = operatorRegistry.declaredMbpsAtEpoch(account, e) * epochSeconds * BYTES_PER_MBIT_SECOND;
            served += epochBytes < epochCap ? epochBytes : epochCap;
        }

        uint256 cap = _shareCap(account, endEpoch, n, timepoint);
        return served < cap ? served : cap;
    }

    /// @dev Per-operator share cap (ADR 036), read at the proposal snapshot.
    ///      The cap is sized from the OTHER operators' bytes, so an operator's
    ///      own bytes never raise its own cap: at the cap its weight is
    ///      exactly `capBps` of (others + cap). `FeeRouter` keeps the bytes
    ///      of an address that migrated under that address, so the operator's
    ///      own bytes include the window bytes of every address in its
    ///      `migratedFrom` chain. The walk has no bound, but each link costs
    ///      the operator a fresh address, an acceptance signature and a
    ///      tenure restart, and its gas falls only on reads of that
    ///      operator's votes.
    function _shareCap(address account, uint64 endEpoch, uint64 n, uint256 timepoint) internal view returns (uint256) {
        uint256 own = feeRouter.bytesInWindow(account, endEpoch, n);
        address p = operatorRegistry.migratedFrom(account);
        while (p != address(0)) {
            own += feeRouter.bytesInWindow(p, endEpoch, n);
            p = operatorRegistry.migratedFrom(p);
        }
        uint256 total = feeRouter.totalBytesInWindow(endEpoch, n);
        uint256 others = total > own ? total - own : 0;
        uint256 capBps = voteCapBpsAt(timepoint.toUint48());
        return (others * capBps) / (BPS_DENOMINATOR - capBps);
    }

    /// @dev Last fully-elapsed epoch as of `timepoint`. `hasElapsed = false`
    ///      when no epoch has completed yet. Counting only elapsed epochs makes
    ///      the served-byte read immutable at the proposal snapshot, since
    ///      a `FeeRouter` deposit only ever writes the current epoch's bucket.
    function _endEpoch(uint256 timepoint) private view returns (uint64 endEpoch, bool hasElapsed) {
        uint64 cur = uint64(timepoint / feeRouter.epochLength());
        if (cur == 0) return (0, false);
        return (cur - 1, true);
    }

    /// @dev Linear ramp from 0 → 1e18 over `rampMonths × SECONDS_PER_MONTH`
    ///      since `start`, the first second of the operator's current run.
    ///      Full weight once tenure passes the horizon; 0 without a run.
    function _ageRampScaled(uint256 start, uint256 timepoint, uint256 rampMonths) internal pure returns (uint256) {
        if (start == 0) return 0;
        if (timepoint <= start) return 0;
        uint256 elapsed = timepoint - start;
        uint256 horizon = rampMonths * SECONDS_PER_MONTH;
        if (elapsed >= horizon) return RAMP_SCALE;
        return (elapsed * RAMP_SCALE) / horizon;
    }

    // -----------------------------------------------------------------
    // Governance-tunable parameters
    // -----------------------------------------------------------------

    /// @notice Lower the per-operator vote cap in bps. Must be called through
    ///         the timelock. The cap is decrease-only, down to the 1% floor.
    ///         The new value is checkpointed at `clock()`; in-flight proposals
    ///         whose snapshot is earlier read the prior value. The one call to
    ///         this Governor that leaves a proposal ordinary.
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
    function relay(address, uint256, bytes calldata) external payable override onlyGovernance {
        revert RelayDisabled();
    }

    // -----------------------------------------------------------------
    // Vote delegation (ADR 009 / ADR 026 — Governor Bravo pattern)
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
    ///         the caller, in one transaction.
    function castVotesByDelegate(uint256 proposalId, address[] calldata delegators, uint8 support)
        external
        returns (uint256 totalWeight)
    {
        address caller = _msgSender();
        for (uint256 i = 0; i < delegators.length; ++i) {
            _requireDelegatee(delegators[i], caller);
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
    ///         proposal is classified sensitive or ordinary here.
    function propose(
        address[] memory targets,
        uint256[] memory values,
        bytes[] memory calldatas,
        string memory description
    ) public override returns (uint256 proposalId) {
        if (!_timelock.hasRole(PROPOSER_ROLE, address(this))) revert GovernorNotProposer();
        proposalId = super.propose(targets, values, calldatas, description);
        if (_isSensitive(targets, calldatas)) {
            _sensitive[proposalId] = true;
            emit SensitiveProposal(proposalId);
        }
    }

    /// @dev True when any call changes the fee recipient or who may act on the
    ///      protocol (ADR 009 § Sensitive proposals).
    function _isSensitive(address[] memory targets, bytes[] memory calldatas) private view returns (bool) {
        for (uint256 i = 0; i < targets.length; ++i) {
            address target = targets[i];
            bytes memory data = calldatas[i];
            bytes4 selector;
            bytes32 role;
            // slither-disable-next-line assembly
            assembly ("memory-safe") {
                if gt(mload(data), 3) { selector := mload(add(data, 32)) }
                if gt(mload(data), 35) { role := mload(add(data, 36)) }
            }
            if (target == address(_timelock)) return true;
            if (target == address(this) && selector != this.setVoteCapBps.selector) return true;
            if (selector == SET_FEE_RECIPIENT || selector == REGISTER_REGIONAL_BODY) return true;
            if (selector == DEREGISTER_REGIONAL_BODY) return true;
            if (
                (selector == IAccessControl.grantRole.selector
                        || selector == IAccessControl.revokeRole.selector
                        || selector == IAccessControl.renounceRole.selector) && role != VETTER_ROLE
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
