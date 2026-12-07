// SPDX-License-Identifier: MIT
pragma solidity 0.8.28;

import { GovernedAccessControl } from "./GovernedAccessControl.sol";
import { ReentrancyGuard } from "@openzeppelin/contracts/utils/ReentrancyGuard.sol";
import { SunsettingPausable } from "./SunsettingPausable.sol";
import { SafeERC20 } from "@openzeppelin/contracts/token/ERC20/utils/SafeERC20.sol";
import { IERC20 } from "@openzeppelin/contracts/token/ERC20/IERC20.sol";

import { IFeeRouter } from "./interfaces/IFeeRouter.sol";

/// @title FeeRouter
/// @notice Governance-chain receiver of payment-chain sweeps (ADR 016 §
///         Contract: FeeRouter). A bridge adapter receives a sweep and calls
///         `deposit` with the USDC that arrived. The router pays the whole
///         amount to the fee recipient in the same call and holds no USDC.
/// @dev    Deposits earn no vote weight. Weight comes from declared capacity
///         (ADR 036), so no caller can credit any operator through this
///         contract.
contract FeeRouter is IFeeRouter, GovernedAccessControl, ReentrancyGuard, SunsettingPausable {
    using SafeERC20 for IERC20;

    // -----------------------------------------------------------------
    // Roles
    // -----------------------------------------------------------------

    /// @notice Holder of `pause` and `unpause` (the emergency multisig).
    bytes32 public constant PAUSER_ROLE = keccak256("PAUSER_ROLE");

    // -----------------------------------------------------------------
    // Immutables and storage
    // -----------------------------------------------------------------

    /// @notice The settlement token.
    // forge-lint: disable-next-line(screaming-snake-case-immutable)
    IERC20 public immutable usdc;

    /// @inheritdoc IFeeRouter
    address public override feeRecipient;

    // -----------------------------------------------------------------
    // Events
    // -----------------------------------------------------------------

    /// @notice `depositor` paid `amount` USDC to the fee recipient.
    event Deposited(address indexed depositor, uint256 amount);
    /// @notice The fee recipient changed.
    event FeeRecipientUpdated(address indexed oldAddr, address indexed newAddr);

    // -----------------------------------------------------------------
    // Errors
    // -----------------------------------------------------------------

    /// @notice A required address is zero.
    error ZeroAddress();
    /// @notice A deposit moved no USDC.
    error ZeroAmount();
    /// @notice `setFeeRecipient` names its caller, the Timelock. Every proposal
    ///         executes through the Timelock, so an ordinary proposal could
    ///         move the fees it holds (ADR 009 § Other protocol parameters).
    error RecipientIsGovernance(address recipient);

    // -----------------------------------------------------------------
    // Constructor
    // -----------------------------------------------------------------

    /// @param usdc_         USDC token address.
    /// @param feeRecipient_ Receives every deposit.
    /// @param admin         `DEFAULT_ADMIN_ROLE` + `GOVERNANCE_ROLE` holder.
    constructor(IERC20 usdc_, address feeRecipient_, address admin) {
        if (address(usdc_) == address(0) || feeRecipient_ == address(0) || admin == address(0)) revert ZeroAddress();

        usdc = usdc_;
        feeRecipient = feeRecipient_;

        _grantRole(DEFAULT_ADMIN_ROLE, admin);
        _grantRole(GOVERNANCE_ROLE, admin);
        // Deploy renounces DEFAULT_ADMIN_ROLE, freezing the role table.
        // PAUSER_ROLE is rotatable by FOUNDATION_ROLE, so the foundation can
        // evict a compromised emergency pauser without the Timelock delay.
        _setRoleAdmin(PAUSER_ROLE, FOUNDATION_ROLE);
    }

    // -----------------------------------------------------------------
    // Deposit
    // -----------------------------------------------------------------

    /// @inheritdoc IFeeRouter
    function deposit(uint256 amount) external override nonReentrant whenNotPaused {
        if (amount == 0) revert ZeroAmount();
        usdc.safeTransferFrom(msg.sender, feeRecipient, amount);
        emit Deposited(msg.sender, amount);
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

    // -----------------------------------------------------------------
    // Pause control
    // -----------------------------------------------------------------

    /// @notice Block `deposit`. Bridge messages stay valid until unpause.
    function pause() external onlyRole(PAUSER_ROLE) {
        _requirePauseWindowOpen();
        _pause();
    }

    /// @notice Lift the pause.
    function unpause() external onlyRole(PAUSER_ROLE) {
        _unpause();
    }
}
