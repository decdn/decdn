// SPDX-License-Identifier: MIT
pragma solidity 0.8.28;

import { Checkpoints } from "@openzeppelin/contracts/utils/structs/Checkpoints.sol";
import { SafeCast } from "@openzeppelin/contracts/utils/math/SafeCast.sol";

/// @title DeclaredMbpsHistoryLib
/// @notice Holds each operator's paid capacity `d = max(declaredMbps, floor)`
///         for `OperatorRegistry`, keyed by the epoch it takes effect, so the
///         capacity of any epoch can be read back (`atEpoch`) for the ADR 036
///         vote-credit clamp.
/// @dev    `record` and `atEpoch` are `public`, so they compile into this
///         library's own bytecode and run in `OperatorRegistry`'s storage
///         through a linked DELEGATECALL.
library DeclaredMbpsHistoryLib {
    using Checkpoints for Checkpoints.Trace208;
    using SafeCast for uint256;

    /// @notice Record that `operator` pays for `mbps` from `fromEpoch` on.
    ///         Epochs only move forward, so `fromEpoch` never falls below the
    ///         last recorded key; a second record for the same epoch replaces
    ///         the first.
    function record(
        mapping(address => Checkpoints.Trace208) storage history,
        address operator,
        uint64 fromEpoch,
        uint256 mbps
    ) public {
        // slither-disable-next-line unused-return
        history[operator].push(uint256(fromEpoch).toUint48(), mbps.toUint208());
    }

    /// @notice The capacity `operator` pays for in `epoch`: the newest record
    ///         at or before it, or 0 when none exists.
    function atEpoch(mapping(address => Checkpoints.Trace208) storage history, address operator, uint64 epoch)
        public
        view
        returns (uint256)
    {
        return history[operator].upperLookupRecent(uint256(epoch).toUint48());
    }
}
