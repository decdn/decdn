// SPDX-License-Identifier: MIT
pragma solidity 0.8.28;

/// @title IOperatorRegistry
/// @notice The `OperatorRegistry` reads other protocol contracts make:
///         `DecdnGovernor` reads participation, tenure and declared capacity,
///         and `OriginAssignment` checks registration and follows a `migrate`
///         (ADR 042, ADR 036 § Formula).
/// @dev    Epochs are `block.timestamp / epochLength()`.
interface IOperatorRegistry {
    /// @notice The epoch length in seconds (7 days).
    function epochLength() external view returns (uint64);

    /// @notice True while `operator` holds a registered node. Origins register
    ///         with no deposit, so registration alone says nothing about
    ///         participation.
    function isRegistered(address operator) external view returns (bool);

    /// @notice The address `operator` migrated its registration to, or zero.
    ///         A migrated address never registers or migrates again, and an
    ///         address that ever registered is never a migration target, so a
    ///         chain of `migratedTo` reads ends.
    function migratedTo(address operator) external view returns (address);

    /// @notice True when `operator` participates in `epoch`: it is registered
    ///         and its deposit covers that epoch's burn. Answers for the
    ///         operator's current run of participation; epochs before it read
    ///         false. Epochs after the current one are projected at the
    ///         current rate.
    function isParticipating(address operator, uint64 epoch) external view returns (bool);

    /// @notice First epoch of the operator's current run of participation,
    ///         or 0 while it has none. A lapse, a deregistration or a
    ///         `withdraw` that leaves a run that has not started short of its
    ///         first epoch ends the run. A `rejoin`, or a `fund` from the operator's own address, that covers one
    ///         epoch starts a new one, and so does a `migrate`. A `fund` from
    ///         another caller starts no run. `DecdnGovernor` ramps vote weight
    ///         from no earlier than the start of this epoch.
    function participatingSince(address operator) external view returns (uint64);

    /// @notice The capacity the operator pays for in `epoch`, in Mbps:
    ///         `max(declaredMbps, floor)` as it stood when the epoch began.
    ///         A declaration takes effect from the epoch after it. Returns 0
    ///         before the operator's first run. The value says nothing about
    ///         participation; callers check `isParticipating` for that.
    function declaredMbpsAtEpoch(address operator, uint64 epoch) external view returns (uint256);

    /// @notice The network sum of the capacity operators pay for in `epoch`,
    ///         in Mbps. It counts every operator whose stored account holds a
    ///         run, so a lapsed operator stays in the sum until someone calls
    ///         `poke` for it. The sum is therefore at least the sum of
    ///         `declaredMbpsAtEpoch` over the participating operators. A join,
    ///         a raise or a withdrawal never leaves capacity in the sum that
    ///         the deposit does not cover for the next epoch at the rate of
    ///         that call. A read for a past epoch never changes.
    function totalDeclaredMbpsAtEpoch(uint64 epoch) external view returns (uint256);
}
