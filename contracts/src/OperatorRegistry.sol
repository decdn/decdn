// SPDX-License-Identifier: MIT
pragma solidity 0.8.28;

import { GovernedAccessControl } from "./GovernedAccessControl.sol";
import { ReentrancyGuard } from "@openzeppelin/contracts/utils/ReentrancyGuard.sol";
import { SunsettingPausable } from "./SunsettingPausable.sol";
import { SafeERC20 } from "@openzeppelin/contracts/token/ERC20/utils/SafeERC20.sol";
import { IERC20 } from "@openzeppelin/contracts/token/ERC20/IERC20.sol";
import { ERC20Burnable } from "@openzeppelin/contracts/token/ERC20/extensions/ERC20Burnable.sol";
import { Checkpoints } from "@openzeppelin/contracts/utils/structs/Checkpoints.sol";
import { Math } from "@openzeppelin/contracts/utils/math/Math.sol";
import { SafeCast } from "@openzeppelin/contracts/utils/math/SafeCast.sol";
import { SignatureChecker } from "@openzeppelin/contracts/utils/cryptography/SignatureChecker.sol";
import { MessageHashUtils } from "@openzeppelin/contracts/utils/cryptography/MessageHashUtils.sol";

import { IOperatorRegistry } from "./interfaces/IOperatorRegistry.sol";
import { IEd25519Verifier } from "./interfaces/IEd25519Verifier.sol";
import { DeclaredMbpsHistoryLib } from "./DeclaredMbpsHistoryLib.sol";

/// @title OperatorRegistry
/// @notice Binds iroh NodeIds to operator addresses (ADR 003 § Node Registry)
///         and holds each operator's TOKEN deposit. Every 7-day epoch the
///         registry burns `d × k × totalSupply / 1e18` from the deposit of each
///         participating operator, where `d = max(declaredMbps, floor)`
///         (ADR 042). Participation gates the DHT and vote credit.
/// @dev    The charge is lazy. The registry keeps a cumulative rate index
///         `I(e) = Σ rate(e')`, one append-only entry per epoch, with
///         `rate(e) = k × totalSupply / 1e18` read when epoch `e` is first
///         appended. The first settling call (or `scaleK`) in an epoch
///         appends it and any skipped epochs, all at the rate read then. An
///         operator's charge since its last touch is
///         `d × (I(end) − I(paidThrough))`, where `end` is the current epoch
///         or the epoch before the lapse epoch, whichever comes first. The
///         lapse epoch is the first epoch whose cumulative charge exceeds the
///         deposit; a binary search over `I` finds it. Settling burns the
///         charge.
///
///         Joining, rejoining and declarations take effect from the next
///         epoch, so the current epoch is always paid at the values it began
///         with. A lapse is sticky: the operator stays out until its own
///         `fund` or `rejoin`. A pause never blocks `fund`, `rejoin`, `withdraw` or
///         `deregisterNode`.
///
///         Origins register with no deposit and never participate.
contract OperatorRegistry is IOperatorRegistry, GovernedAccessControl, ReentrancyGuard, SunsettingPausable {
    using SafeERC20 for IERC20;
    using SafeCast for uint256;
    using Checkpoints for Checkpoints.Trace208;

    // -----------------------------------------------------------------
    // Roles and constants
    // -----------------------------------------------------------------

    bytes32 public constant PAUSER_ROLE = keccak256("PAUSER_ROLE");

    /// @notice The epoch length shared with `FeeRouter`.
    uint64 public constant EPOCH_LENGTH = 7 days;

    /// @notice Bounds on the governable `minDeclaredMbps`.
    uint256 public constant MIN_DECLARED_MBPS_FLOOR = 100;
    uint256 public constant MIN_DECLARED_MBPS_CEILING = 1000;

    /// @notice Largest declaration an operator may make (1 Tbps).
    uint256 public constant MAX_DECLARED_MBPS = 1_000_000;

    /// @notice `scaleK` bounds, in bps of `k` at the start of the epoch.
    uint256 public constant K_STEP_DOWN_FLOOR_BPS = 5000;
    uint256 public constant K_STEP_UP_CEILING_BPS = 12_000;

    uint256 internal constant BPS_DENOMINATOR = 10_000;
    uint256 internal constant WAD = 1e18;

    uint256 internal constant MULTIADDR_COOLDOWN_CEILING = 1 days;
    uint256 internal constant MAX_MULTIADDR_SIZE_FLOOR = 64;
    uint256 internal constant MAX_MULTIADDR_SIZE_CEILING = 1024;
    uint256 internal constant MAX_REGION_HINT_BYTES = 16;

    /// @dev Domain tag of the `migrate` acceptance message.
    bytes32 internal constant MIGRATE_TAG = keccak256("decdn.OperatorRegistry.migrate");

    /// @inheritdoc IOperatorRegistry
    function epochLength() external pure override returns (uint64) {
        return EPOCH_LENGTH;
    }

    // -----------------------------------------------------------------
    // Immutable wiring
    // -----------------------------------------------------------------

    /// @notice The TOKEN deposits are held and burned in.
    // forge-lint: disable-next-line(screaming-snake-case-immutable)
    IERC20 public immutable token;
    // forge-lint: disable-next-line(screaming-snake-case-immutable)
    IEd25519Verifier public immutable ed25519Verifier;
    /// @notice The first epoch of the rate index: the epoch after the one the
    ///         registry was deployed in. No operator participates in the
    ///         deploy epoch, since a run starts the epoch after its join.
    // forge-lint: disable-next-line(screaming-snake-case-immutable)
    uint64 public immutable startEpoch;

    // -----------------------------------------------------------------
    // Storage: deposits and the burn
    // -----------------------------------------------------------------

    /// @dev One slot per operator.
    ///      - `deposit`: TOKEN held for the operator, settled through
    ///        `paidThrough`.
    ///      - `paidThrough`: the epoch of the operator's last settlement. Every
    ///        epoch of the run up to it is charged.
    ///      - `since`: first epoch of the current run, 0 while none runs.
    ///        Invariant: `since != 0` implies a registered node and
    ///        `paidThrough >= since - 1`.
    ///      - `floor`: the `minDeclaredMbps` captured when the run began, cut
    ///        by later declarations; 0 while no run.
    ///      - `mbps`: the operator's declared capacity.
    struct Account {
        uint128 deposit;
        uint32 paidThrough;
        uint32 since;
        uint32 floor;
        uint32 mbps;
    }

    mapping(address operator => Account) internal _accounts;

    /// @dev Charges settled in the current call, burned at its end by
    ///      `burnsCharges`.
    uint256 internal transient _pendingBurn;

    /// @notice The address an operator migrated its registration to, or
    ///         zero. An address that migrated can never register, be funded,
    ///         declare or migrate again.
    mapping(address operator => address newAddress) public migratedTo;

    /// @notice The epoch the operator's current NodeId was bound.
    mapping(address operator => uint64) public nodeIdBoundEpoch;

    /// @dev `_cum[i] = I(startEpoch + i - 1)`; `_cum[0] = 0`. The index holds
    ///      epochs `startEpoch .. startEpoch + _cum.length - 2`.
    uint256[] internal _cum;

    /// @notice Burn share per Mbps per epoch, 18 decimals: one epoch's rate
    ///         is `k × totalSupply / 1e18` TOKEN-wei per Mbps. Always above 0.
    uint256 public k;
    /// @dev `k` when the epoch `_kEpoch` began, the base of `scaleK`'s limits.
    uint256 internal _kAtEpochStart;
    uint64 internal _kEpoch;

    /// @notice The floor a joining operator takes: `floor(op)` is set to this
    ///         value when a run begins. Bounded [100, 1000].
    uint256 public minDeclaredMbps;

    /// @dev Per-operator history of `d`, keyed by the epoch it takes effect.
    mapping(address operator => Checkpoints.Trace208) internal _effectiveMbpsHistory;

    /// @dev Network sum of `d` over the operators whose stored account holds a
    ///      run, keyed by the epoch it takes effect. Every write lands at the
    ///      next epoch, so keys only grow and a read for a past epoch never
    ///      changes. A lapse counts only once someone settles the operator
    ///      (`poke`), so the sum is at least the sum of the participating
    ///      operators' capacity.
    Checkpoints.Trace208 internal _totalMbpsHistory;

    // -----------------------------------------------------------------
    // Storage: node registry (ADR 003 § Node Registry, ADR 019)
    // -----------------------------------------------------------------

    struct NodeInfo {
        bytes32 nodeId;
        // `ethAddress` (20B) + `active` (1B) + `lastMultiaddrUpdate` (8B)
        // pack into one slot.
        address ethAddress;
        bool active;
        uint64 lastMultiaddrUpdate;
        bytes multiaddrs;
        string regionHint;
    }

    mapping(address operator => NodeInfo) internal _nodes;
    mapping(bytes32 nodeId => address operator) public nodeIdToAddress;
    mapping(address operator => bytes32 nodeId) public addressToNodeId;
    mapping(bytes32 nodeId => uint64) public registrationNonce;

    address[] internal _registeredAddrs;
    mapping(address operator => uint256 onePlusIndex) internal _registeredIndex;

    uint256 public multiaddrUpdateCooldown;
    uint256 public maxMultiaddrSize;

    /// @notice The operator-terms hash new registrants accept (ADR 019 §
    ///         Governance-canonical terms version).
    bytes32 public currentTermsHash;

    // -----------------------------------------------------------------
    // Events
    // -----------------------------------------------------------------

    /// @notice `from` added `amount` to `operator`'s deposit.
    event Funded(address indexed operator, address indexed from, uint256 amount, uint256 newDeposit);
    /// @notice `operator` withdrew `amount` of its deposit to `to`.
    event Withdrawn(address indexed operator, address indexed to, uint256 amount, uint256 newDeposit);
    /// @notice A settlement burned `amount` from `operator`'s deposit for the
    ///         epochs through `throughEpoch`.
    event Charged(address indexed operator, uint256 amount, uint64 throughEpoch);
    /// @notice `operator` participates from `sinceEpoch` with `floorMbps`.
    event Joined(address indexed operator, uint64 sinceEpoch, uint256 floorMbps);
    /// @notice `operator`'s deposit did not cover `epoch`, so its run ended
    ///         before it.
    event Lapsed(address indexed operator, uint64 epoch);
    /// @notice `operator` ended its run by leaving the registry.
    event Left(address indexed operator, uint64 epoch);
    /// @notice `operator` pays for `effectiveMbps` from `fromEpoch`.
    event EffectiveMbpsUpdated(address indexed operator, uint64 fromEpoch, uint256 effectiveMbps);
    /// @notice Governance scaled `k` in `epoch`. The new value applies from
    ///         the next epoch.
    event KScaled(uint64 indexed epoch, uint256 oldK, uint256 newK);
    event MinDeclaredMbpsUpdated(uint256 oldValue, uint256 newValue);
    event MultiaddrUpdateCooldownUpdated(uint256 oldValue, uint256 newValue);
    event MaxMultiaddrSizeUpdated(uint256 oldValue, uint256 newValue);

    event NodeRegistered(
        bytes32 indexed nodeId,
        address indexed ethAddress,
        bytes multiaddrs,
        string regionHint,
        uint64 registrationNonce
    );
    /// @notice `ethAddress` holds `nodeId`, bound in `boundEpoch`.
    event NodeIdBound(address indexed ethAddress, bytes32 indexed nodeId, uint64 boundEpoch);
    event NodeMultiaddrUpdated(bytes32 indexed nodeId, bytes multiaddrs);
    // ADR 019 § Terms Acceptance.
    event TermsAccepted(bytes32 indexed nodeId, bytes32 indexed termsHash, uint256 timestamp);
    event CurrentTermsHashUpdated(bytes32 oldHash, bytes32 newHash);
    event NodeDeregistered(bytes32 indexed nodeId);
    event NodeIdReclaimed(bytes32 indexed nodeId, address indexed previousOwner);
    /// @notice `from` moved its registration, deposit and declaration to `to`.
    event Migrated(address indexed from, address indexed to);
    // ADR 030: region self-attestation.
    event RegionUpdated(bytes32 indexed nodeId, string oldRegion, string newRegion);
    /// @notice The operator's declared capacity changed. The paid capacity
    ///         follows from the next epoch (`EffectiveMbpsUpdated`).
    event MbpsDeclared(address indexed operator, uint256 oldMbps, uint256 newMbps);

    // -----------------------------------------------------------------
    // Errors
    // -----------------------------------------------------------------

    error ZeroAddress();
    error ZeroAmount();
    error ZeroNodeId();
    error ParamOutOfBounds(uint256 value, uint256 floor, uint256 ceiling);
    error DeclaredMbpsTooHigh(uint256 mbps, uint256 ceiling);
    error InsufficientDeposit(uint256 requested, uint256 available);
    error NodeAlreadyRegistered();
    error NodeIdAlreadyBound(address currentOwner);
    error AddressAlreadyBound(bytes32 currentNodeId);
    error InvalidEd25519Signature();
    error TermsHashMismatch(bytes32 provided, bytes32 expected);
    error ZeroTermsHash();
    error MultiaddrsTooLarge(uint256 size, uint256 ceiling);
    error MultiaddrCooldownActive(uint256 readyAt);
    error NodeNotActive();
    error NodeIdNotBound(bytes32 nodeId);
    error RegionHintTooLong(uint256 size, uint256 ceiling);
    /// @notice The address migrated its registration away.
    error AddressMigrated(address operator);
    /// @notice The operator already participates or is due to from the next
    ///         epoch.
    error AlreadyParticipating();
    /// @notice `scaleK` named an epoch other than the current one.
    error WrongEpoch(uint64 named, uint64 current);
    /// @notice `scaleK` would leave `k` outside 50%-120% of its value at the
    ///         start of the epoch, or at 0.
    error KStepOutOfBounds(uint256 newK, uint256 kAtEpochStart);
    /// @notice `migrate` targets the caller, or an address that registered,
    ///         holds a node id or migrated before.
    error MigrationTargetUsed(address target);
    /// @notice The new address did not sign the migration.
    error InvalidAcceptance();

    // -----------------------------------------------------------------
    // Constructor
    // -----------------------------------------------------------------

    /// @param token_                   TOKEN (or the beta TOKEN); burnable.
    /// @param ed25519Verifier_         Verifier for the NodeId ownership proof.
    /// @param admin                    Initial `DEFAULT_ADMIN_ROLE` + `GOVERNANCE_ROLE`.
    /// @param k_                       Launch burn share per Mbps per epoch, 18 decimals.
    /// @param multiaddrUpdateCooldown_ Initial multiaddr-update cooldown.
    /// @param maxMultiaddrSize_        Initial multiaddrs byte-length cap.
    /// @param currentTermsHash_        Genesis operator-terms hash (ADR 019 § Terms Acceptance).
    constructor(
        IERC20 token_,
        IEd25519Verifier ed25519Verifier_,
        address admin,
        uint256 k_,
        uint256 multiaddrUpdateCooldown_,
        uint256 maxMultiaddrSize_,
        bytes32 currentTermsHash_
    ) {
        if (address(token_) == address(0) || address(ed25519Verifier_) == address(0) || admin == address(0)) {
            revert ZeroAddress();
        }
        if (k_ == 0) revert KStepOutOfBounds(0, 0);
        if (currentTermsHash_ == bytes32(0)) revert ZeroTermsHash();
        _enforceMultiaddrCooldownBounds(multiaddrUpdateCooldown_);
        _enforceMaxMultiaddrSizeBounds(maxMultiaddrSize_);

        token = token_;
        ed25519Verifier = ed25519Verifier_;
        startEpoch = _epoch() + 1;
        _cum.push(0);
        k = k_;
        _kEpoch = _epoch();
        _kAtEpochStart = k_;
        minDeclaredMbps = MIN_DECLARED_MBPS_FLOOR;
        multiaddrUpdateCooldown = multiaddrUpdateCooldown_;
        maxMultiaddrSize = maxMultiaddrSize_;
        currentTermsHash = currentTermsHash_;

        _grantRole(DEFAULT_ADMIN_ROLE, admin);
        _grantRole(GOVERNANCE_ROLE, admin);
        // Deploy renounces DEFAULT_ADMIN_ROLE, freezing the role table (#2028).
        // PAUSER_ROLE stays rotatable under GOVERNANCE_ROLE.
        _setRoleAdmin(PAUSER_ROLE, GOVERNANCE_ROLE);
    }

    /// @dev Burn the charges the function settled, after it has written all
    ///      its state.
    modifier burnsCharges() {
        _;
        uint256 charge = _pendingBurn;
        if (charge != 0) {
            _pendingBurn = 0;
            ERC20Burnable(address(token)).burn(charge);
        }
    }

    // -----------------------------------------------------------------
    // Deposit
    // -----------------------------------------------------------------

    /// @notice Add `amount` TOKEN from the caller to `operator`'s deposit.
    ///         Permissionless, so an operator tops up from any wallet. When
    ///         the caller is the operator, a registered operator with no run
    ///         joins from the next epoch if the new deposit covers one epoch
    ///         at the current rate. A fund from any other caller only adds to
    ///         the deposit and never starts a run: a run burns the deposit,
    ///         so only the operator starts one. Never paused.
    function fund(address operator, uint256 amount) external nonReentrant burnsCharges {
        if (operator == address(0)) revert ZeroAddress();
        if (amount == 0) revert ZeroAmount();
        if (migratedTo[operator] != address(0)) revert AddressMigrated(operator);
        token.safeTransferFrom(msg.sender, address(this), amount);
        Account memory a = _settle(operator);
        a.deposit = (uint256(a.deposit) + amount).toUint128();
        // `since == 0` is the "no run" sentinel, never a compared amount.
        // slither-disable-next-line incorrect-equality
        if (a.since == 0 && msg.sender == operator && _nodes[operator].active) _tryJoin(operator, a);
        _accounts[operator] = a;
        emit Funded(operator, msg.sender, amount, a.deposit);
    }

    /// @notice Settle `operator`'s charges through the current epoch. A
    ///         lapse the settlement finds ends the run and leaves the network
    ///         capacity sum from the next epoch (`totalDeclaredMbpsAtEpoch`).
    ///         Permissionless: the charge is due whoever settles it, and an
    ///         operator with no run settles nothing. Never paused.
    function poke(address operator) external nonReentrant burnsCharges {
        // `since == 0` is the "no run" sentinel, never a compared amount.
        // slither-disable-next-line incorrect-equality
        if (_accounts[operator].since == 0) return;
        _settle(operator);
    }

    /// @notice Settle the caller's charges, then send `amount` of its deposit
    ///         to `to`. `type(uint256).max` withdraws all of it, and reverts
    ///         `ZeroAmount` when the settled deposit is 0. The current
    ///         epoch is already paid, so a withdrawal never escapes a charge;
    ///         a deposit left short of the next epoch lapses at that epoch.
    ///         Never paused.
    function withdraw(uint256 amount, address to) external nonReentrant burnsCharges {
        if (to == address(0)) revert ZeroAddress();
        Account memory a = _settle(msg.sender);
        if (amount == type(uint256).max) amount = a.deposit;
        // A zero-amount guard, never a compared balance: `max` resolves to the
        // deposit first, so an empty deposit withdraws nothing and reverts.
        // slither-disable-next-line incorrect-equality
        if (amount == 0) revert ZeroAmount();
        if (amount > a.deposit) revert InsufficientDeposit(amount, a.deposit);
        a.deposit -= uint128(amount);
        _accounts[msg.sender] = a;
        token.safeTransfer(to, amount);
        emit Withdrawn(msg.sender, to, amount, a.deposit);
    }

    /// @notice Start a new run from the next epoch. The caller must be
    ///         registered, hold no run, and hold a deposit that covers one
    ///         epoch at the current rate. Tenure restarts. Never paused.
    function rejoin() external nonReentrant burnsCharges {
        Account memory a = _settle(msg.sender);
        if (!_nodes[msg.sender].active) revert NodeNotActive();
        if (a.since != 0) revert AlreadyParticipating();
        if (!_tryJoin(msg.sender, a)) {
            revert InsufficientDeposit(_effectiveMbps(a.mbps, minDeclaredMbps) * _rate(), a.deposit);
        }
        _accounts[msg.sender] = a;
    }

    /// @notice Declare serving capacity in Mbps. The operator pays for
    ///         `max(mbps, floor)` from the next epoch. During a run the
    ///         declaration also lowers the operator's floor to the live
    ///         `minDeclaredMbps` when that is lower. An address that migrated
    ///         away cannot declare.
    function declareMbps(uint256 mbps) external nonReentrant whenNotPaused burnsCharges {
        if (mbps > MAX_DECLARED_MBPS) revert DeclaredMbpsTooHigh(mbps, MAX_DECLARED_MBPS);
        if (migratedTo[msg.sender] != address(0)) revert AddressMigrated(msg.sender);
        Account memory a = _settle(msg.sender);
        uint256 old = a.mbps;
        uint256 oldD = _effectiveMbps(a.mbps, a.floor);
        a.mbps = uint32(mbps);
        if (a.since != 0) {
            if (minDeclaredMbps < a.floor) a.floor = uint32(minDeclaredMbps);
            uint256 newD = _effectiveMbps(a.mbps, a.floor);
            _recordEffective(msg.sender, _epoch() + 1, newD);
            _moveTotal(oldD, newD);
        }
        _accounts[msg.sender] = a;
        emit MbpsDeclared(msg.sender, old, mbps);
    }

    // -----------------------------------------------------------------
    // Region self-attestation (ADR 030)
    // -----------------------------------------------------------------

    /// @notice Update the caller's self-attested region.
    function updateRegion(string calldata newRegion) external whenNotPaused {
        if (bytes(newRegion).length > MAX_REGION_HINT_BYTES) {
            revert RegionHintTooLong({ size: bytes(newRegion).length, ceiling: MAX_REGION_HINT_BYTES });
        }
        NodeInfo storage info = _nodes[msg.sender];
        if (!info.active) revert NodeNotActive();
        string memory oldRegion = info.regionHint;
        info.regionHint = newRegion;
        emit RegionUpdated(info.nodeId, oldRegion, newRegion);
    }

    // -----------------------------------------------------------------
    // Node registry (ADR 003 § Node Registry)
    // -----------------------------------------------------------------

    /// @notice Register the caller's node. Needs no deposit: an origin
    ///         registers and never funds one. A caller whose deposit covers
    ///         one epoch at the current rate also joins from the next epoch.
    /// @param termsHash Operator-terms hash the caller accepts. Must equal
    ///        `currentTermsHash` (ADR 019 § Terms Acceptance).
    function registerNode(
        bytes32 nodeId,
        bytes calldata multiaddrs,
        string calldata regionHint,
        bytes32 termsHash,
        bytes calldata ed25519Signature
    ) external nonReentrant whenNotPaused burnsCharges {
        if (termsHash != currentTermsHash) revert TermsHashMismatch(termsHash, currentTermsHash);
        if (migratedTo[msg.sender] != address(0)) revert AddressMigrated(msg.sender);
        if (nodeId == bytes32(0)) revert ZeroNodeId();
        if (multiaddrs.length > maxMultiaddrSize) {
            revert MultiaddrsTooLarge({ size: multiaddrs.length, ceiling: maxMultiaddrSize });
        }
        if (bytes(regionHint).length > MAX_REGION_HINT_BYTES) {
            revert RegionHintTooLong({ size: bytes(regionHint).length, ceiling: MAX_REGION_HINT_BYTES });
        }
        if (_nodes[msg.sender].active) revert NodeAlreadyRegistered();
        _checkBindingOneToOne(nodeId);
        uint64 usedRegistrationNonce = _verifyEd25519OwnershipSignature(nodeId, ed25519Signature);

        uint64 epoch = _epoch();
        if (addressToNodeId[msg.sender] != nodeId) nodeIdBoundEpoch[msg.sender] = epoch;
        nodeIdToAddress[nodeId] = msg.sender;
        addressToNodeId[msg.sender] = nodeId;

        NodeInfo storage info = _nodes[msg.sender];
        info.nodeId = nodeId;
        info.ethAddress = msg.sender;
        info.active = true;
        info.lastMultiaddrUpdate = uint64(block.timestamp);
        info.multiaddrs = multiaddrs;
        info.regionHint = regionHint;
        _addToRegisteredSet(msg.sender);

        Account memory a = _settle(msg.sender);
        _tryJoin(msg.sender, a);
        _accounts[msg.sender] = a;

        emit NodeRegistered(nodeId, msg.sender, multiaddrs, regionHint, usedRegistrationNonce);
        emit NodeIdBound(msg.sender, nodeId, nodeIdBoundEpoch[msg.sender]);
        // forge-lint: disable-next-line(block-timestamp)
        emit TermsAccepted(nodeId, termsHash, block.timestamp);
    }

    /// @notice Leave the registry. Ends the run; the deposit stays
    ///         withdrawable. Never paused.
    function deregisterNode() external nonReentrant burnsCharges {
        NodeInfo storage info = _nodes[msg.sender];
        if (!info.active) revert NodeNotActive();
        bytes32 nodeId = info.nodeId;
        info.active = false;
        registrationNonce[nodeId] += 1;
        _removeFromRegisteredSet(msg.sender);
        _leave(msg.sender);
        emit NodeDeregistered(nodeId);
    }

    /// @notice Bind a new NodeId to the caller (iroh key rotation). Records
    ///         the bind epoch.
    function bindNodeId(bytes32 nodeId, bytes calldata ed25519Signature) external nonReentrant whenNotPaused {
        if (nodeId == bytes32(0)) revert ZeroNodeId();
        if (migratedTo[msg.sender] != address(0)) revert AddressMigrated(msg.sender);
        address nodeIdOwner = nodeIdToAddress[nodeId];
        if (nodeIdOwner != address(0) && nodeIdOwner != msg.sender) revert NodeIdAlreadyBound(nodeIdOwner);

        _verifyEd25519OwnershipSignature(nodeId, ed25519Signature);

        bytes32 oldNodeId = addressToNodeId[msg.sender];
        if (oldNodeId != bytes32(0) && oldNodeId != nodeId) {
            delete nodeIdToAddress[oldNodeId];
            registrationNonce[oldNodeId] += 1;
        }
        if (oldNodeId != nodeId) nodeIdBoundEpoch[msg.sender] = _epoch();

        nodeIdToAddress[nodeId] = msg.sender;
        addressToNodeId[msg.sender] = nodeId;
        if (_nodes[msg.sender].active) _nodes[msg.sender].nodeId = nodeId;

        emit NodeIdBound(msg.sender, nodeId, nodeIdBoundEpoch[msg.sender]);
    }

    /// @notice Take a NodeId back from its current holder with the NodeId's
    ///         own Ed25519 proof. A holder registered under it leaves the
    ///         registry and its run ends. An address that migrated away
    ///         cannot reclaim.
    function reclaimNodeId(bytes32 nodeId, bytes calldata ed25519Signature)
        external
        nonReentrant
        whenNotPaused
        burnsCharges
    {
        if (nodeId == bytes32(0)) revert ZeroNodeId();
        if (migratedTo[msg.sender] != address(0)) revert AddressMigrated(msg.sender);
        address currentHolder = nodeIdToAddress[nodeId];
        if (currentHolder == address(0)) revert NodeIdNotBound(nodeId);

        _verifyEd25519OwnershipSignature(nodeId, ed25519Signature);

        NodeInfo storage info = _nodes[currentHolder];
        if (info.nodeId == nodeId) {
            if (info.active) {
                info.active = false;
                _removeFromRegisteredSet(currentHolder);
                _leave(currentHolder);
                emit NodeDeregistered(nodeId);
            }
            info.nodeId = bytes32(0);
        }
        delete nodeIdToAddress[nodeId];
        delete addressToNodeId[currentHolder];
        registrationNonce[nodeId] += 1;

        emit NodeIdReclaimed(nodeId, currentHolder);
    }

    /// @notice Move the caller's registration, NodeId, deposit and
    ///         declaration to `newAddress`, which has never registered, holds
    ///         no NodeId and did not migrate before. A deposit `newAddress`
    ///         already holds joins the moved one, so funding the target cannot
    ///         block the move. The caller settles first. A run in progress
    ///         carries over, but tenure restarts at the current epoch, and
    ///         `newAddress` holds no capacity until the next one. The move
    ///         increments the NodeId's registration nonce. The caller can never
    ///         register again.
    /// @param acceptance `newAddress`'s signature (EOA or ERC-1271) over
    ///        `migrationDigest(msg.sender, newAddress)`. It accepts the move
    ///        and the current operator terms.
    function migrate(address newAddress, bytes calldata acceptance) external nonReentrant whenNotPaused burnsCharges {
        address from = msg.sender;
        NodeInfo storage oldInfo = _nodes[from];
        if (!oldInfo.active) revert NodeNotActive();
        if (newAddress == address(0)) revert ZeroAddress();
        if (
            newAddress == from || _nodes[newAddress].ethAddress != address(0) || migratedTo[newAddress] != address(0)
                || addressToNodeId[newAddress] != bytes32(0)
        ) revert MigrationTargetUsed(newAddress);
        if (!SignatureChecker.isValidSignatureNow(newAddress, migrationDigest(from, newAddress), acceptance)) {
            revert InvalidAcceptance();
        }

        Account memory a = _settle(from);
        uint64 epoch = _epoch();
        if (a.since != 0) {
            // The current epoch is paid; tenure restarts with it.
            if (a.since <= epoch) {
                // The capacity paid for the current epoch stays with `from`,
                // whose `FeeRouter` counter holds what it credited. The new
                // address holds none for it, so one epoch's burn buys one
                // epoch's cap however often the operator moves.
                a.since = uint32(epoch);
                _recordEffective(newAddress, epoch, 0);
                _recordEffective(newAddress, epoch + 1, _effectiveMbps(a.mbps, a.floor));
            } else {
                _recordEffective(newAddress, a.since, _effectiveMbps(a.mbps, a.floor));
            }
        }
        // An unregistered address never runs, so its account is a bare
        // deposit; it joins the moved one.
        a.deposit += _accounts[newAddress].deposit;
        _accounts[newAddress] = a;
        delete _accounts[from];
        migratedTo[from] = newAddress;

        bytes32 nodeId = oldInfo.nodeId;
        NodeInfo storage info = _nodes[newAddress];
        info.nodeId = nodeId;
        info.ethAddress = newAddress;
        info.active = true;
        info.lastMultiaddrUpdate = oldInfo.lastMultiaddrUpdate;
        info.multiaddrs = oldInfo.multiaddrs;
        info.regionHint = oldInfo.regionHint;
        oldInfo.active = false;
        oldInfo.nodeId = bytes32(0);

        nodeIdToAddress[nodeId] = newAddress;
        addressToNodeId[newAddress] = nodeId;
        delete addressToNodeId[from];
        // Every ownership signature made for the NodeId before the move dies
        // with it, whatever address it names.
        registrationNonce[nodeId] += 1;
        uint64 boundEpoch = nodeIdBoundEpoch[from];
        nodeIdBoundEpoch[newAddress] = boundEpoch;
        delete nodeIdBoundEpoch[from];

        uint256 idx = _registeredIndex[from];
        _registeredAddrs[idx - 1] = newAddress;
        _registeredIndex[newAddress] = idx;
        delete _registeredIndex[from];

        emit Migrated(from, newAddress);
        emit NodeIdBound(newAddress, nodeId, boundEpoch);
        // forge-lint: disable-next-line(block-timestamp)
        emit TermsAccepted(nodeId, currentTermsHash, block.timestamp);
    }

    /// @notice The message `newAddress` signs (EIP-191 personal message) to
    ///         accept a migration from `from`.
    function migrationDigest(address from, address newAddress) public view returns (bytes32) {
        return MessageHashUtils.toEthSignedMessageHash(
            keccak256(abi.encode(MIGRATE_TAG, block.chainid, address(this), from, newAddress, currentTermsHash))
        );
    }

    function updateMultiaddrs(bytes calldata multiaddrs) external whenNotPaused {
        NodeInfo storage info = _nodes[msg.sender];
        if (!info.active) revert NodeNotActive();
        if (multiaddrs.length > maxMultiaddrSize) {
            revert MultiaddrsTooLarge({ size: multiaddrs.length, ceiling: maxMultiaddrSize });
        }
        uint256 readyAt = info.lastMultiaddrUpdate + multiaddrUpdateCooldown;
        // forge-lint: disable-next-line(block-timestamp)
        if (block.timestamp < readyAt) revert MultiaddrCooldownActive(readyAt);
        info.multiaddrs = multiaddrs;
        info.lastMultiaddrUpdate = uint64(block.timestamp);
        emit NodeMultiaddrUpdated(info.nodeId, multiaddrs);
    }

    // -----------------------------------------------------------------
    // Governance
    // -----------------------------------------------------------------

    /// @notice Scale `k` by `bps / 10_000` in `epoch`, which must be the
    ///         current epoch. The result must stay within 50%-120% of `k` at
    ///         the start of the epoch, so overlapping steps share one epoch's
    ///         limit, and above 0. The current epoch is appended at the old
    ///         `k` first, so the step applies from the next epoch.
    function scaleK(uint256 bps, uint64 epoch) external onlyRole(GOVERNANCE_ROLE) {
        uint64 cur = _epoch();
        if (epoch != cur) revert WrongEpoch(epoch, cur);
        _appendThrough(cur);
        uint256 oldK = k;
        if (_kEpoch != cur) {
            _kEpoch = cur;
            _kAtEpochStart = oldK;
        }
        uint256 base = _kAtEpochStart;
        // `scaled` is the new `k` in bps units, so the bounds compare before
        // the division rounds.
        uint256 scaled = oldK * bps;
        uint256 newK = scaled / BPS_DENOMINATOR;
        if (newK == 0 || scaled < base * K_STEP_DOWN_FLOOR_BPS || scaled > base * K_STEP_UP_CEILING_BPS) {
            revert KStepOutOfBounds(newK, base);
        }
        k = newK;
        emit KScaled(cur, oldK, newK);
    }

    /// @notice Set the floor joining operators take, within [100, 1000] Mbps.
    ///         A raise reaches only operators that join or rejoin after it. A
    ///         cut reaches a participating operator at its next `declareMbps`.
    function setMinDeclaredMbps(uint256 newMin) external onlyRole(GOVERNANCE_ROLE) {
        if (newMin < MIN_DECLARED_MBPS_FLOOR || newMin > MIN_DECLARED_MBPS_CEILING) {
            revert ParamOutOfBounds(newMin, MIN_DECLARED_MBPS_FLOOR, MIN_DECLARED_MBPS_CEILING);
        }
        uint256 old = minDeclaredMbps;
        minDeclaredMbps = newMin;
        emit MinDeclaredMbpsUpdated(old, newMin);
    }

    /// @notice Swap the operator-terms hash new registrants accept (ADR 019).
    function setCurrentTermsHash(bytes32 newHash) external onlyRole(GOVERNANCE_ROLE) {
        if (newHash == bytes32(0)) revert ZeroTermsHash();
        bytes32 oldHash = currentTermsHash;
        currentTermsHash = newHash;
        emit CurrentTermsHashUpdated(oldHash, newHash);
    }

    function setMultiaddrUpdateCooldown(uint256 newCooldown) external onlyRole(GOVERNANCE_ROLE) {
        _enforceMultiaddrCooldownBounds(newCooldown);
        uint256 oldCooldown = multiaddrUpdateCooldown;
        multiaddrUpdateCooldown = newCooldown;
        emit MultiaddrUpdateCooldownUpdated(oldCooldown, newCooldown);
    }

    function setMaxMultiaddrSize(uint256 newSize) external onlyRole(GOVERNANCE_ROLE) {
        _enforceMaxMultiaddrSizeBounds(newSize);
        uint256 oldSize = maxMultiaddrSize;
        maxMultiaddrSize = newSize;
        emit MaxMultiaddrSizeUpdated(oldSize, newSize);
    }

    function pause() external onlyRole(PAUSER_ROLE) {
        _requirePauseWindowOpen();
        _pause();
    }

    function unpause() external onlyRole(PAUSER_ROLE) {
        _unpause();
    }

    // -----------------------------------------------------------------
    // Views: participation and the burn
    // -----------------------------------------------------------------

    /// @inheritdoc IOperatorRegistry
    function isRegistered(address operator) external view override returns (bool) {
        return _nodes[operator].active;
    }

    /// @inheritdoc IOperatorRegistry
    function isParticipating(address operator, uint64 epoch) public view override returns (bool) {
        Account memory a = _accounts[operator];
        // `since == 0` (no run) and a zero lapse epoch (no lapse) are
        // sentinels.
        // slither-disable-next-line incorrect-equality
        if (a.since == 0 || epoch < a.since) return false;
        if (epoch <= a.paidThrough) return true;
        // slither-disable-next-line incorrect-equality
        return _lapseEpoch(a, epoch, _indexView()) == 0;
    }

    /// @notice True when `operator` participates in the current epoch.
    function isActive(address operator) public view returns (bool) {
        return isParticipating(operator, _epoch());
    }

    /// @inheritdoc IOperatorRegistry
    function participatingSince(address operator) external view override returns (uint64) {
        return _participatingSince(operator);
    }

    function _participatingSince(address operator) internal view returns (uint64) {
        Account memory a = _accounts[operator];
        // slither-disable-next-line incorrect-equality
        if (a.since == 0) return 0;
        uint64 cur = _epoch();
        if (cur > a.paidThrough && _lapseEpoch(a, cur, _indexView()) != 0) return 0;
        return a.since;
    }

    /// @inheritdoc IOperatorRegistry
    function declaredMbpsAtEpoch(address operator, uint64 epoch) external view override returns (uint256) {
        return DeclaredMbpsHistoryLib.atEpoch(_effectiveMbpsHistory, operator, epoch);
    }

    /// @inheritdoc IOperatorRegistry
    function totalDeclaredMbpsAtEpoch(uint64 epoch) external view override returns (uint256) {
        return _totalMbpsHistory.upperLookupRecent(uint256(epoch).toUint48());
    }

    /// @notice The operator's deposit after the charges due through the
    ///         current epoch.
    function projectedDeposit(address operator) external view returns (uint256) {
        Account memory a = _accounts[operator];
        (uint256 charge,,) = _due(a, _epoch(), _indexView());
        return a.deposit - charge;
    }

    /// @notice The burn per Mbps for the current epoch, in TOKEN-wei.
    function currentRate() external view returns (uint256) {
        uint64 cur = _epoch();
        if (cur < startEpoch) return _rate();
        IndexView memory v = _indexView();
        return _cumAt(cur, v) - _cumAt(cur - 1, v);
    }

    /// @notice The cumulative rate index `I(epoch)`, in TOKEN-wei per Mbps.
    ///         Epochs not yet appended are projected at the current rate.
    function cumulativeRate(uint64 epoch) external view returns (uint256) {
        if (epoch < startEpoch) return 0;
        return _cumAt(epoch, _indexView());
    }

    /// @notice The operator's declared capacity, in Mbps.
    function declaredMbps(address operator) external view returns (uint256) {
        return _accounts[operator].mbps;
    }

    /// @notice The operator's floor for its current run, in Mbps; 0 while no
    ///         run.
    function floorMbps(address operator) external view returns (uint256) {
        return _accounts[operator].floor;
    }

    /// @notice The capacity the operator pays for in each epoch of its run,
    ///         `max(declaredMbps, floor)`; `max(declaredMbps,
    ///         minDeclaredMbps)` while no run, which is what a join would
    ///         take.
    function effectiveMbps(address operator) external view returns (uint256) {
        Account memory a = _accounts[operator];
        // slither-disable-next-line incorrect-equality
        return _effectiveMbps(a.mbps, a.since == 0 ? minDeclaredMbps : a.floor);
    }

    /// @notice The operator's settled deposit and the epoch it is settled
    ///         through.
    function depositOf(address operator) external view returns (uint256 deposit, uint64 paidThrough) {
        Account memory a = _accounts[operator];
        return (a.deposit, a.paidThrough);
    }

    // -----------------------------------------------------------------
    // Views: node registry
    // -----------------------------------------------------------------

    /// @notice The operator's bound NodeId (`bytes32(0)` when none) and
    ///         whether it participates now.
    function nodeIdOf(address operator) external view returns (bytes32 nodeId, bool active) {
        nodeId = addressToNodeId[operator];
        active = isActive(operator);
    }

    function getNodeByAddress(address ethAddress) external view returns (NodeInfo memory) {
        return _nodes[ethAddress];
    }

    function isActiveNode(bytes32 nodeId) external view returns (bool) {
        address ethAddress = nodeIdToAddress[nodeId];
        if (ethAddress == address(0)) return false;
        return isActive(ethAddress);
    }

    function getRegisteredNodeCount() external view returns (uint256) {
        return _registeredAddrs.length;
    }

    /// @notice Paginated read of the registered set, with
    ///         `active[i] == isActive(page[i].ethAddress)`,
    ///         `since[i] == participatingSince(page[i].ethAddress)` and
    ///         `boundEpoch[i] == nodeIdBoundEpoch(page[i].ethAddress)`. The page
    ///         holds every registered node, origins and lapsed operators
    ///         included, because each stays payable; `active` gives the
    ///         participating set in the same call, and `since` and
    ///         `boundEpoch` the history a node's admission policy reads.
    function getRegisteredNodes(uint256 offset, uint256 limit)
        external
        view
        returns (NodeInfo[] memory page, bool[] memory active, uint64[] memory since, uint64[] memory boundEpoch)
    {
        uint256 len = _registeredAddrs.length;
        uint256 size = offset >= len ? 0 : Math.min(limit, len - offset);
        page = new NodeInfo[](size);
        active = new bool[](size);
        since = new uint64[](size);
        boundEpoch = new uint64[](size);
        for (uint256 i = 0; i < size; i++) {
            address operator = _registeredAddrs[offset + i];
            page[i] = _nodes[operator];
            active[i] = isActive(operator);
            since[i] = _participatingSince(operator);
            boundEpoch[i] = nodeIdBoundEpoch[operator];
        }
    }

    // -----------------------------------------------------------------
    // Internal: the rate index and settlement
    // -----------------------------------------------------------------

    /// @dev The index as stored, plus the rate an unappended epoch would get.
    struct IndexView {
        uint64 lastEpoch;
        uint256 lastCum;
        uint256 rate;
    }

    function _epoch() internal view returns (uint64) {
        // forge-lint: disable-next-line(block-timestamp)
        return uint64(block.timestamp / EPOCH_LENGTH);
    }

    /// @dev One epoch's burn per Mbps at the live `k` and supply.
    function _rate() internal view returns (uint256) {
        return Math.mulDiv(k, token.totalSupply(), WAD);
    }

    function _indexView() internal view returns (IndexView memory v) {
        uint256 len = _cum.length;
        v.lastEpoch = startEpoch + uint64(len) - 2;
        v.lastCum = _cum[len - 1];
        v.rate = _rate();
    }

    /// @dev `I(epoch)` for `epoch >= startEpoch - 1`, projecting unappended
    ///      epochs at `v.rate`.
    function _cumAt(uint64 epoch, IndexView memory v) internal view returns (uint256) {
        if (epoch <= v.lastEpoch) return _cum[epoch + 1 - startEpoch];
        return v.lastCum + uint256(epoch - v.lastEpoch) * v.rate;
    }

    /// @dev Append every epoch through `epoch` at the live `k` and supply.
    function _appendThrough(uint64 epoch) internal {
        uint256 len = _cum.length;
        uint256 target = uint256(epoch) + 2 - startEpoch;
        if (len >= target) return;
        uint256 r = _rate();
        uint256 last = _cum[len - 1];
        for (; len < target; len++) {
            last += r;
            _cum.push(last);
        }
    }

    function _effectiveMbps(uint256 mbps, uint256 floor) internal pure returns (uint256) {
        return mbps > floor ? mbps : floor;
    }

    /// @dev First epoch in `(paidThrough, until]` whose cumulative charge
    ///      exceeds the deposit, or 0 when the deposit covers them all.
    function _lapseEpoch(Account memory a, uint64 until, IndexView memory v) internal view returns (uint64) {
        uint64 p = a.paidThrough;
        if (until <= p) return 0;
        uint256 d = _effectiveMbps(a.mbps, a.floor);
        uint256 base = _cumAt(p, v);
        uint256 dep = a.deposit;
        if (d * (_cumAt(until, v) - base) <= dep) return 0;
        uint64 lo = p + 1;
        uint64 hi = until;
        while (lo < hi) {
            uint64 mid = lo + (hi - lo) / 2;
            if (d * (_cumAt(mid, v) - base) > dep) hi = mid;
            else lo = mid + 1;
        }
        return lo;
    }

    /// @dev The charge due through `cur`, the last charged epoch, and the
    ///      lapse epoch (0 when none).
    function _due(Account memory a, uint64 cur, IndexView memory v)
        internal
        view
        returns (uint256 charge, uint64 end, uint64 lapse)
    {
        // slither-disable-next-line incorrect-equality
        if (a.since == 0 || cur <= a.paidThrough) return (0, a.paidThrough, 0);
        lapse = _lapseEpoch(a, cur, v);
        // slither-disable-next-line incorrect-equality
        end = lapse == 0 ? cur : lapse - 1;
        charge = _effectiveMbps(a.mbps, a.floor) * (_cumAt(end, v) - _cumAt(a.paidThrough, v));
    }

    /// @dev Append the index through the current epoch and charge `operator`
    ///      through it (or up to its lapse). The charge joins `_pendingBurn`,
    ///      which `burnsCharges` burns once the calling function has written
    ///      all its state. Returns the settled account for the caller to
    ///      modify and store.
    function _settle(address operator) internal returns (Account memory a) {
        uint64 cur = _epoch();
        _appendThrough(cur);
        a = _accounts[operator];
        (uint256 charge, uint64 end, uint64 lapse) = _due(a, cur, _indexView());
        if (lapse != 0) {
            _moveTotal(_effectiveMbps(a.mbps, a.floor), 0);
            a.since = 0;
            a.floor = 0;
            emit Lapsed(operator, lapse);
        }
        a.deposit -= uint128(charge);
        a.paidThrough = uint32(cur);
        _accounts[operator] = a;
        if (charge != 0) {
            _pendingBurn += charge;
            emit Charged(operator, charge, end);
        }
    }

    /// @dev Start a run from the next epoch when the deposit covers one epoch
    ///      at the current rate. `a` must be settled and hold no run. The
    ///      settle sets `paidThrough` to the current epoch, which keeps the
    ///      invariant the index reads need: `since != 0` implies
    ///      `paidThrough >= startEpoch - 1`.
    function _tryJoin(address operator, Account memory a) internal returns (bool) {
        uint256 floor = minDeclaredMbps;
        uint256 d = _effectiveMbps(a.mbps, floor);
        if (a.deposit < d * _rate()) return false;
        uint64 since = _epoch() + 1;
        a.since = uint32(since);
        a.floor = uint32(floor);
        _recordEffective(operator, since, d);
        _moveTotal(0, d);
        emit Joined(operator, since, floor);
        return true;
    }

    /// @dev Settle and end the run of an operator leaving the registry.
    function _leave(address operator) internal {
        Account memory a = _settle(operator);
        if (a.since != 0) {
            _moveTotal(_effectiveMbps(a.mbps, a.floor), 0);
            a.since = 0;
            a.floor = 0;
            _accounts[operator] = a;
            emit Left(operator, _epoch());
        }
    }

    /// @dev Replace `from_` with `to_` in the network capacity sum from the
    ///      next epoch.
    function _moveTotal(uint256 from_, uint256 to_) internal {
        uint256 next = _totalMbpsHistory.latest() + to_ - from_;
        // slither-disable-next-line unused-return
        _totalMbpsHistory.push(uint256(_epoch() + 1).toUint48(), next.toUint208());
    }

    function _recordEffective(address operator, uint64 fromEpoch, uint256 d) internal {
        DeclaredMbpsHistoryLib.record(_effectiveMbpsHistory, operator, fromEpoch, d);
        emit EffectiveMbpsUpdated(operator, fromEpoch, d);
    }

    // -----------------------------------------------------------------
    // Internal: registry helpers
    // -----------------------------------------------------------------

    function _checkBindingOneToOne(bytes32 nodeId) internal view {
        address nodeIdOwner = nodeIdToAddress[nodeId];
        if (nodeIdOwner != address(0) && nodeIdOwner != msg.sender) revert NodeIdAlreadyBound(nodeIdOwner);
        bytes32 currentBinding = addressToNodeId[msg.sender];
        if (currentBinding != bytes32(0) && currentBinding != nodeId) revert AddressAlreadyBound(currentBinding);
    }

    function _verifyEd25519OwnershipSignature(bytes32 nodeId, bytes calldata sig) internal view returns (uint64 nonce) {
        nonce = registrationNonce[nodeId];
        bytes32 messageHash = keccak256(abi.encodePacked(nodeId, msg.sender, block.chainid, nonce));
        if (!ed25519Verifier.verify(nodeId, messageHash, sig)) revert InvalidEd25519Signature();
    }

    function _addToRegisteredSet(address operator) internal {
        if (_registeredIndex[operator] != 0) return;
        _registeredAddrs.push(operator);
        _registeredIndex[operator] = _registeredAddrs.length;
    }

    function _removeFromRegisteredSet(address operator) internal {
        uint256 onePlusIdx = _registeredIndex[operator];
        if (onePlusIdx == 0) return;
        uint256 idx = onePlusIdx - 1;
        uint256 lastIdx = _registeredAddrs.length - 1;
        if (idx != lastIdx) {
            address swapped = _registeredAddrs[lastIdx];
            _registeredAddrs[idx] = swapped;
            _registeredIndex[swapped] = idx + 1;
        }
        _registeredAddrs.pop();
        delete _registeredIndex[operator];
    }

    function _enforceMultiaddrCooldownBounds(uint256 value) internal pure {
        if (value > MULTIADDR_COOLDOWN_CEILING) revert ParamOutOfBounds(value, 0, MULTIADDR_COOLDOWN_CEILING);
    }

    function _enforceMaxMultiaddrSizeBounds(uint256 value) internal pure {
        if (value < MAX_MULTIADDR_SIZE_FLOOR || value > MAX_MULTIADDR_SIZE_CEILING) {
            revert ParamOutOfBounds(value, MAX_MULTIADDR_SIZE_FLOOR, MAX_MULTIADDR_SIZE_CEILING);
        }
    }
}
