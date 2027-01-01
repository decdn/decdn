// SPDX-License-Identifier: MIT
pragma solidity 0.8.28;

/// @title IFeeRouter
/// @notice External surface of `FeeRouter`: the governance-chain recipient of
///         payment-chain sweeps (ADR 016 § Contract: FeeRouter, ADR 026 §
///         Fee split). It pays the USDC that bridges mint to it to the fee
///         recipient.
interface IFeeRouter {
    /// @notice Pay the router's whole USDC balance to the fee recipient. Any
    ///         caller may call it.
    function forward() external;

    /// @notice The address `forward` pays.
    function feeRecipient() external view returns (address);
}
