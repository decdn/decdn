// SPDX-License-Identifier: MIT
pragma solidity 0.8.28;

import { GovernedAccessControl } from "./GovernedAccessControl.sol";
import { ReentrancyGuard } from "@openzeppelin/contracts/utils/ReentrancyGuard.sol";
import { SunsettingPausable } from "./SunsettingPausable.sol";
import { SafeERC20 } from "@openzeppelin/contracts/token/ERC20/utils/SafeERC20.sol";
import { IERC20 } from "@openzeppelin/contracts/token/ERC20/IERC20.sol";

import { IFeeRouter } from "./interfaces/IFeeRouter.sol";

/// @title FeeRouter
/// @notice Governance-chain recipient of payment-chain sweeps (ADR 016 §
///         Contract: FeeRouter). A bridge mints each sweep's USDC straight to
///         the router, with no call to it. `forward` then pays the whole
///         balance to the fee recipient, so several sweeps need one `forward`.
/// @dev    USDC arrives while the router is paused too, and waits for the
///         unpause. A new fee recipient takes whatever is not forwarded yet.
///         Fees earn no vote weight: weight comes from declared capacity (ADR
///         036).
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

    /// @notice `forward` paid `amount` USDC to `recipient`.
    event Forwarded(address indexed recipient, uint256 amount);
    /// @notice The fee recipient changed.
    event FeeRecipientUpdated(address indexed oldAddr, address indexed newAddr);

    // -----------------------------------------------------------------
    // Errors
    // -----------------------------------------------------------------

    /// @notice A required address is zero.
    error ZeroAddress();
    /// @notice The router holds no USDC to forward.
    error ZeroAmount();
    /// @notice `setFeeRecipient` names its caller, the Timelock. Every proposal
    ///         executes through the Timelock, so an ordinary proposal could
    ///         move the fees it holds (ADR 009 § Other protocol parameters).
    error RecipientIsGovernance(address recipient);

    // -----------------------------------------------------------------
    // Constructor
    // -----------------------------------------------------------------

    /// @param usdc_         USDC token address.
    /// @param feeRecipient_ Receives every forwarded fee.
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
    // Forward
    // -----------------------------------------------------------------

    /// @inheritdoc IFeeRouter
    function forward() external override nonReentrant whenNotPaused {
        uint256 amount = usdc.balanceOf(address(this));
        // A donation only raises `amount`, so nobody can hold the balance at 0.
        // slither-disable-next-line incorrect-equality
        if (amount == 0) revert ZeroAmount();
        address recipient = feeRecipient;
        emit Forwarded(recipient, amount);
        usdc.safeTransfer(recipient, amount);
    }

    // -----------------------------------------------------------------
    // Governance
    // -----------------------------------------------------------------

    /// @notice Set the address `forward` pays. A sensitive proposal in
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

    /// @notice Block `forward`. Sweeps still mint to the router and wait.
    function pause() external onlyRole(PAUSER_ROLE) {
        _requirePauseWindowOpen();
        _pause();
    }

    /// @notice Lift the pause.
    function unpause() external onlyRole(PAUSER_ROLE) {
        _unpause();
    }
}
