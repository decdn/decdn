// SPDX-License-Identifier: MIT
pragma solidity 0.8.28;

/// @title IFeeRouter
/// @notice External surface of `FeeRouter`: the governance-chain receiver of
///         payment-chain sweeps (ADR 016 § Contract: FeeRouter, ADR 026 §
///         Fee split). It moves the USDC a bridge adapter received to the
///         fee recipient and holds none.
interface IFeeRouter {
    /// @notice Move `amount` USDC from the caller (normally a bridge adapter;
    ///         any caller may call it) to the fee recipient.
    function deposit(uint256 amount) external;

    /// @notice The address every deposit pays.
    function feeRecipient() external view returns (address);
}
