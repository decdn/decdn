// SPDX-License-Identifier: MIT
pragma solidity 0.8.28;

/// @title ICapacityBondActivity
/// @notice Consumer-side view of `CapacityBond.isActive` (ADR 003
///         § NodeId-to-Ethereum Binding, ADR 016 § Off-Chain Read API).
///         `OriginAssignment` reads it for origin authorization. Kept
///         focused — mirroring `ICapacityBondEpoch` — so consumers link only
///         the read they need.
/// @dev    Returns `true` iff `operator` is registered with an active bond
///         at or above its floor and holds a tenure (non-zero floor); `false`
///         for unregistered, sub-floor, or tenure-less operators. Bond that
///         `unbond` released does not count.
interface ICapacityBondActivity {
    function isActive(address operator) external view returns (bool);
}
