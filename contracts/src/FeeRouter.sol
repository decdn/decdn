// SPDX-License-Identifier: MIT
pragma solidity 0.8.28;

import { GovernedAccessControl } from "./GovernedAccessControl.sol";
import { ReentrancyGuard } from "@openzeppelin/contracts/utils/ReentrancyGuard.sol";
import { SunsettingPausable } from "./SunsettingPausable.sol";
import { SafeERC20 } from "@openzeppelin/contracts/token/ERC20/utils/SafeERC20.sol";
import { IERC20 } from "@openzeppelin/contracts/token/ERC20/IERC20.sol";
import { Checkpoints } from "@openzeppelin/contracts/utils/structs/Checkpoints.sol";
import { Math } from "@openzeppelin/contracts/utils/math/Math.sol";
import { Time } from "@openzeppelin/contracts/utils/types/Time.sol";

import { IFeeRouter } from "./interfaces/IFeeRouter.sol";
import { IOperatorRegistry } from "./interfaces/IOperatorRegistry.sol";

/// @title FeeRouter
/// @notice Governance-chain receiver of payment-chain sweeps and the canonical
///         served-bytes accountant (ADR 016 § Contract: FeeRouter, ADR 036).
///         A bridge adapter receives a sweep and calls `depositSweep` with the
///         USDC that arrived; the sweep earns weight only from a known pool
///         (ADR 016 § Bridge adapters). `deposit` credits only its caller.
/// @dev    Each deposit pays the whole amount to the fee recipient in the same
///         call; the router holds no USDC. The deposit credits vote weight
///         only while the operator participates, priced on the USDC paid and
///         clamped to the operator's paid capacity for the arrival epoch.
contract FeeRouter is IFeeRouter, GovernedAccessControl, ReentrancyGuard, SunsettingPausable {
    using SafeERC20 for IERC20;
    using Checkpoints for Checkpoints.Trace208;

    // -----------------------------------------------------------------
    // Roles
    // -----------------------------------------------------------------

    /// @notice Holder of `pause` and `unpause` (the emergency multisig).
    bytes32 public constant PAUSER_ROLE = keccak256("PAUSER_ROLE");

    // -----------------------------------------------------------------
    // Constants
    // -----------------------------------------------------------------

    /// @dev 1 MiB in bytes, the unit `deliveryFloor` prices.
    uint256 internal constant BYTES_PER_MIB = 1_048_576;

    /// @dev Bytes per second carried by one Mbps (1e6 bits / 8).
    uint256 internal constant BYTES_PER_MBPS_SECOND = 125_000;

    // Window bounds (ADR 036 § Governable parameters with safety bounds).
    uint64 internal constant WINDOW_EPOCHS_FLOOR = 4;
    uint64 internal constant WINDOW_EPOCHS_CEILING = 26;

    // Delivery-floor bounds (ADR 016 § Tunable Economics).
    uint256 internal constant DELIVERY_FLOOR_MIN = 1;
    uint256 internal constant DELIVERY_FLOOR_MAX = 1000;

    // -----------------------------------------------------------------
    // Immutables
    // -----------------------------------------------------------------

    /// @notice The settlement token.
    // forge-lint: disable-next-line(screaming-snake-case-immutable)
    IERC20 public immutable usdc;

    /// @inheritdoc IFeeRouter
    // forge-lint: disable-next-line(screaming-snake-case-immutable)
    IOperatorRegistry public immutable override operatorRegistry;

    /// @inheritdoc IFeeRouter
    /// @dev Immutable; changing it would shift every stored epoch index.
    // forge-lint: disable-next-line(screaming-snake-case-immutable)
    uint64 public immutable override epochLength;

    // -----------------------------------------------------------------
    // Storage
    // -----------------------------------------------------------------

    /// @inheritdoc IFeeRouter
    address public override feeRecipient;
    /// @inheritdoc IFeeRouter
    uint256 public override deliveryFloor;

    mapping(address operator => mapping(uint64 epoch => uint256)) internal _bytesPerEpoch;
    mapping(uint64 epoch => uint256) internal _totalBytesPerEpoch;

    /// @dev The pools whose sweeps earn weight, per receiving adapter and
    ///      CCTP source domain. Set by `setKnownPool`.
    mapping(address adapter => mapping(uint32 sourceDomain => mapping(address pool => bool))) internal _knownPools;

    /// @dev Checkpointed `windowEpochs` history. `DecdnGovernor` reads it at a
    ///      proposal's snapshot, so a setter change never shifts an in-flight
    ///      vote.
    Checkpoints.Trace208 internal _windowEpochsHistory;

    // -----------------------------------------------------------------
    // Events
    // -----------------------------------------------------------------

    /// @notice One deposit landed. `credit` is the bytes added to
    ///         `bytesPerEpoch[operator][epoch]`; `epoch` is the arrival epoch.
    event Deposited(
        address indexed depositor,
        address indexed operator,
        uint256 amount,
        uint256 servedBytes,
        uint256 credit,
        uint64 indexed epoch
    );
    /// @notice The weight-credit price changed.
    event DeliveryFloorUpdated(uint256 oldValue, uint256 newValue);
    /// @notice The fee recipient changed.
    event FeeRecipientUpdated(address indexed oldAddr, address indexed newAddr);
    /// @notice The trailing-window length changed.
    event WindowEpochsUpdated(uint64 oldValue, uint64 newValue);
    /// @notice A pool was added to (`known`) or removed from the known pools
    ///         of `adapter` on `sourceDomain`.
    event KnownPoolSet(address indexed adapter, uint32 indexed sourceDomain, address indexed pool, bool known);

    // -----------------------------------------------------------------
    // Errors
    // -----------------------------------------------------------------

    /// @notice A required address is zero.
    error ZeroAddress();
    /// @notice A deposit moved no USDC.
    error ZeroAmount();
    /// @notice `deliveryFloor` is outside [1, 1000].
    error DeliveryFloorOutOfBounds(uint256 value);
    /// @notice `windowEpochs` is outside [4, 26].
    error WindowOutOfBounds(uint64 value, uint64 floor, uint64 ceiling);
    /// @notice The constructor got a zero epoch length.
    error ZeroEpochLength();
    /// @notice The registry and the router disagree on the epoch length.
    error EpochLengthMismatch(uint64 registryEpoch, uint64 routerEpoch);
    /// @notice `setFeeRecipient` names its caller, the Timelock. Every proposal
    ///         executes through the Timelock, so an ordinary proposal could
    ///         move the fees it holds (ADR 009 § Other protocol parameters).
    error RecipientIsGovernance(address recipient);

    // -----------------------------------------------------------------
    // Constructor
    // -----------------------------------------------------------------

    /// @param usdc_             USDC token address.
    /// @param operatorRegistry_ `OperatorRegistry`, read on every deposit.
    /// @param feeRecipient_     Receives every deposit.
    /// @param epochLength_      Epoch length (1 week). Must equal the registry's.
    /// @param windowEpochs_     Initial trailing-window length (bounded [4, 26]).
    /// @param deliveryFloor_    Initial weight-credit price (bounded [1, 1000]).
    /// @param admin             `DEFAULT_ADMIN_ROLE` + `GOVERNANCE_ROLE` holder.
    constructor(
        IERC20 usdc_,
        IOperatorRegistry operatorRegistry_,
        address feeRecipient_,
        uint64 epochLength_,
        uint64 windowEpochs_,
        uint256 deliveryFloor_,
        address admin
    ) {
        if (
            address(usdc_) == address(0) || address(operatorRegistry_) == address(0) || feeRecipient_ == address(0)
                || admin == address(0)
        ) revert ZeroAddress();
        if (epochLength_ == 0) revert ZeroEpochLength();
        uint64 registryEpoch = operatorRegistry_.epochLength();
        if (registryEpoch != epochLength_) revert EpochLengthMismatch(registryEpoch, epochLength_);
        _enforceWindowBounds(windowEpochs_);
        _enforceFloorBounds(deliveryFloor_);

        usdc = usdc_;
        operatorRegistry = operatorRegistry_;
        epochLength = epochLength_;
        feeRecipient = feeRecipient_;
        deliveryFloor = deliveryFloor_;
        // The window is bounded to [4, 26], so the uint208 cast is exact.
        // slither-disable-next-line unused-return
        _windowEpochsHistory.push(Time.timestamp(), uint208(uint256(windowEpochs_)));

        _grantRole(DEFAULT_ADMIN_ROLE, admin);
        _grantRole(GOVERNANCE_ROLE, admin);
        // Deploy renounces DEFAULT_ADMIN_ROLE, freezing the role table.
        // PAUSER_ROLE stays rotatable under GOVERNANCE_ROLE so a timelocked
        // proposal can evict a compromised emergency pauser.
        _setRoleAdmin(PAUSER_ROLE, GOVERNANCE_ROLE);
    }

    // -----------------------------------------------------------------
    // Deposit
    // -----------------------------------------------------------------

    /// @inheritdoc IFeeRouter
    function deposit(uint256 servedBytes, uint256 amount) external override nonReentrant whenNotPaused {
        _deposit(msg.sender, servedBytes, amount, true);
    }

    /// @inheritdoc IFeeRouter
    function depositSweep(uint32 sourceDomain, address pool, address operator, uint256 servedBytes, uint256 amount)
        external
        override
        nonReentrant
        whenNotPaused
    {
        if (operator == address(0)) revert ZeroAddress();
        _deposit(operator, servedBytes, amount, _knownPools[msg.sender][sourceDomain][pool]);
    }

    /// @inheritdoc IFeeRouter
    function isKnownPool(address adapter, uint32 sourceDomain, address pool) external view override returns (bool) {
        return _knownPools[adapter][sourceDomain][pool];
    }

    // -----------------------------------------------------------------
    // Views — bytes accounting
    // -----------------------------------------------------------------

    /// @inheritdoc IFeeRouter
    function bytesPerEpoch(address operator, uint64 epoch) external view override returns (uint256) {
        return _bytesPerEpoch[operator][epoch];
    }

    /// @inheritdoc IFeeRouter
    function totalBytesPerEpoch(uint64 epoch) external view override returns (uint256) {
        return _totalBytesPerEpoch[epoch];
    }

    /// @inheritdoc IFeeRouter
    function bytesInWindow(address operator, uint64 endEpoch, uint64 n) external view override returns (uint256 sum) {
        if (n == 0) return 0;
        // No legitimate caller needs a window above the governable ceiling,
        // and an unclamped `n` is an unbounded loop.
        if (n > WINDOW_EPOCHS_CEILING) n = WINDOW_EPOCHS_CEILING;
        uint64 startEpoch = endEpoch + 1 > n ? endEpoch + 1 - n : 0;
        for (uint64 e = startEpoch; e <= endEpoch; e++) {
            sum += _bytesPerEpoch[operator][e];
        }
    }

    /// @inheritdoc IFeeRouter
    function totalBytesInWindow(uint64 endEpoch, uint64 n) external view override returns (uint256 sum) {
        if (n == 0) return 0;
        if (n > WINDOW_EPOCHS_CEILING) n = WINDOW_EPOCHS_CEILING;
        uint64 startEpoch = endEpoch + 1 > n ? endEpoch + 1 - n : 0;
        for (uint64 e = startEpoch; e <= endEpoch; e++) {
            sum += _totalBytesPerEpoch[e];
        }
    }

    /// @inheritdoc IFeeRouter
    function windowEpochs() public view override returns (uint64) {
        return uint64(_windowEpochsHistory.latest());
    }

    /// @inheritdoc IFeeRouter
    function windowEpochsAt(uint48 timepoint) external view override returns (uint64) {
        return uint64(_windowEpochsHistory.upperLookupRecent(timepoint));
    }

    // -----------------------------------------------------------------
    // Governance
    // -----------------------------------------------------------------

    /// @notice Set the address every deposit pays. A sensitive proposal in
    ///         `DecdnGovernor` (ADR 009 § Sensitive proposals). The caller
    ///         holds `GOVERNANCE_ROLE`, so it cannot name itself.
    function setFeeRecipient(address newAddr) external onlyRole(GOVERNANCE_ROLE) {
        if (newAddr == address(0)) revert ZeroAddress();
        if (newAddr == msg.sender) revert RecipientIsGovernance(newAddr);
        address old = feeRecipient;
        feeRecipient = newAddr;
        emit FeeRecipientUpdated(old, newAddr);
    }

    /// @notice Add `pool` on CCTP domain `sourceDomain` to the known pools of
    ///         `adapter` (`known`), or remove it. A sweep from a known pool
    ///         earns weight; any other sweep pays the fee recipient and earns
    ///         none (ADR 016 § Bridge adapters).
    function setKnownPool(address adapter, uint32 sourceDomain, address pool, bool known)
        external
        onlyRole(GOVERNANCE_ROLE)
    {
        if (adapter == address(0) || pool == address(0)) revert ZeroAddress();
        _knownPools[adapter][sourceDomain][pool] = known;
        emit KnownPoolSet(adapter, sourceDomain, pool, known);
    }

    /// @notice Set the weight-credit price (bounded [1, 1000]).
    function setDeliveryFloor(uint256 newFloor) external onlyRole(GOVERNANCE_ROLE) {
        _enforceFloorBounds(newFloor);
        uint256 old = deliveryFloor;
        deliveryFloor = newFloor;
        emit DeliveryFloorUpdated(old, newFloor);
    }

    /// @notice Set the trailing-window length (bounded [4, 26]).
    function setWindowEpochs(uint64 newWindow) external onlyRole(GOVERNANCE_ROLE) {
        _enforceWindowBounds(newWindow);
        uint64 old = windowEpochs();
        // slither-disable-next-line unused-return
        _windowEpochsHistory.push(Time.timestamp(), uint208(uint256(newWindow)));
        emit WindowEpochsUpdated(old, newWindow);
    }

    // -----------------------------------------------------------------
    // Pause control
    // -----------------------------------------------------------------

    /// @notice Block both deposit paths. Bridge messages stay valid until
    ///         unpause.
    function pause() external onlyRole(PAUSER_ROLE) {
        _requirePauseWindowOpen();
        _pause();
    }

    /// @notice Lift the pause.
    function unpause() external onlyRole(PAUSER_ROLE) {
        _unpause();
    }

    // -----------------------------------------------------------------
    // Internal
    // -----------------------------------------------------------------

    /// @dev Pay `amount` from the caller to the fee recipient and, if
    ///      `eligible` and `operator` participates in the arrival epoch,
    ///      credit it. `deposit` is always eligible, because it credits only
    ///      its caller; `depositSweep` is eligible only from a known pool.
    function _deposit(address operator, uint256 servedBytes, uint256 amount, bool eligible) internal {
        if (amount == 0) revert ZeroAmount();

        // forge-lint: disable-next-line(block-timestamp)
        uint64 epoch = uint64(block.timestamp / epochLength);
        uint256 credit = 0;
        if (eligible && operatorRegistry.isParticipating(operator, epoch)) {
            credit = _credit(operator, epoch, servedBytes, amount);
        }

        usdc.safeTransferFrom(msg.sender, feeRecipient, amount);

        emit Deposited(msg.sender, operator, amount, servedBytes, credit, epoch);
    }

    /// @dev The USDC-backed credit, clamped to `d(operator, epoch) ×
    ///      epochLength × 125 000` bytes, written to the operator and network
    ///      counters for `epoch`.
    function _credit(address operator, uint64 epoch, uint256 servedBytes, uint256 backing)
        internal
        returns (uint256 credit)
    {
        credit = Math.min(servedBytes, Math.mulDiv(backing, BYTES_PER_MIB, deliveryFloor));
        uint256 cap =
            operatorRegistry.declaredMbpsAtEpoch(operator, epoch) * uint256(epochLength) * BYTES_PER_MBPS_SECOND;
        uint256 used = _bytesPerEpoch[operator][epoch];
        uint256 room = cap > used ? cap - used : 0;
        if (credit > room) credit = room;
        if (credit != 0) {
            _bytesPerEpoch[operator][epoch] = used + credit;
            _totalBytesPerEpoch[epoch] += credit;
        }
    }

    function _enforceWindowBounds(uint64 value) internal pure {
        if (value < WINDOW_EPOCHS_FLOOR || value > WINDOW_EPOCHS_CEILING) {
            revert WindowOutOfBounds(value, WINDOW_EPOCHS_FLOOR, WINDOW_EPOCHS_CEILING);
        }
    }

    function _enforceFloorBounds(uint256 value) internal pure {
        if (value < DELIVERY_FLOOR_MIN || value > DELIVERY_FLOOR_MAX) revert DeliveryFloorOutOfBounds(value);
    }
}
