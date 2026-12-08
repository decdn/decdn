// SPDX-License-Identifier: MIT
pragma solidity 0.8.28;

import { AccessControl } from "@openzeppelin/contracts/access/AccessControl.sol";

/// @title  GovernedAccessControl — an AccessControl whose governance role cannot be renounced.
/// @notice The deploy hands `GOVERNANCE_ROLE` to the Timelock and renounces
///         `DEFAULT_ADMIN_ROLE` to no one (#2028), so no one can grant
///         `GOVERNANCE_ROLE` again. `renounceRole` is the one call that could
///         still remove it, so it reverts for `GOVERNANCE_ROLE`. Every other
///         role stays renounceable: its admin can grant it again (#3054).
///
///         `FOUNDATION_ROLE` is declared here once. It is held by the legal
///         representative's multisig and gates moderation and legal-exposure
///         calls that act without the Timelock delay. `GOVERNANCE_ROLE` is its
///         admin, so the DAO replaces the foundation with a sensitive proposal.
abstract contract GovernedAccessControl is AccessControl {
    /// @notice Holder of every governance setter (the `TimelockController`
    ///         after the deploy handoff).
    bytes32 public constant GOVERNANCE_ROLE = keccak256("GOVERNANCE_ROLE");

    /// @notice Holder of the moderation and legal-exposure calls (regional
    ///         bodies, the vetting policy, origin removal, the operator terms
    ///         hash) and admin of the pauser, emergency and vetter roles. Its
    ///         admin is `GOVERNANCE_ROLE`.
    bytes32 public constant FOUNDATION_ROLE = keccak256("FOUNDATION_ROLE");

    constructor() {
        _setRoleAdmin(FOUNDATION_ROLE, GOVERNANCE_ROLE);
    }

    /// @notice Thrown when a holder tries to renounce `GOVERNANCE_ROLE`.
    error GovernanceRoleNotRenounceable();

    /// @inheritdoc AccessControl
    /// @dev Reverts `GovernanceRoleNotRenounceable` for `GOVERNANCE_ROLE`,
    ///      whoever the caller is.
    function renounceRole(bytes32 role, address callerConfirmation) public virtual override {
        if (role == GOVERNANCE_ROLE) revert GovernanceRoleNotRenounceable();
        super.renounceRole(role, callerConfirmation);
    }
}
