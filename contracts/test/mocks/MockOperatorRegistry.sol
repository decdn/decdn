// SPDX-License-Identifier: MIT
pragma solidity 0.8.28;

import { IOperatorRegistry } from "../../src/interfaces/IOperatorRegistry.sol";

/// @notice Test-only stand-in for `OperatorRegistry`. Tests set each read
///         `DecdnGovernor` and `OriginAssignment` make.
contract MockOperatorRegistry is IOperatorRegistry {
    uint64 public immutable epochLengthValue;

    mapping(address => bool) public registeredOf;
    mapping(address => address) public migratedTo;
    /// @dev Participation in every epoch, unless an epoch-specific value is set.
    mapping(address => bool) public participatingOf;
    mapping(address => mapping(uint64 => bool)) public epochSet;
    mapping(address => mapping(uint64 => bool)) public participatingAtOf;
    mapping(address => uint64) public sinceOf;
    /// @dev Capacity for every epoch, unless an epoch-specific value is set.
    mapping(address => uint256) public mbpsOf;
    mapping(address => mapping(uint64 => uint256)) public mbpsAtOf;
    mapping(address => mapping(uint64 => bool)) public mbpsAtSet;
    uint256 public totalMbps;
    mapping(uint64 => uint256) public totalMbpsAtOf;
    mapping(uint64 => bool) public totalMbpsAtSet;

    constructor(uint64 epochLengthValue_) {
        epochLengthValue = epochLengthValue_;
    }

    /// @notice Registered, participating in every epoch, paying `mbps`.
    function set(address operator, bool participating, uint256 mbps) external {
        registeredOf[operator] = true;
        participatingOf[operator] = participating;
        mbpsOf[operator] = mbps;
    }

    function setRegistered(address operator, bool registered) external {
        registeredOf[operator] = registered;
    }

    function setMigratedTo(address from, address to) external {
        migratedTo[from] = to;
    }

    function setParticipatingAt(address operator, uint64 epoch, bool participating) external {
        epochSet[operator][epoch] = true;
        participatingAtOf[operator][epoch] = participating;
    }

    function setParticipatingSince(address operator, uint64 since) external {
        sinceOf[operator] = since;
    }

    function setDeclaredMbpsAtEpoch(address operator, uint64 epoch, uint256 mbps) external {
        mbpsAtSet[operator][epoch] = true;
        mbpsAtOf[operator][epoch] = mbps;
    }

    function epochLength() external view override returns (uint64) {
        return epochLengthValue;
    }

    function isRegistered(address operator) external view override returns (bool) {
        return registeredOf[operator];
    }

    /// @dev Participation implies registration, as on the real registry.
    function isParticipating(address operator, uint64 epoch) external view override returns (bool) {
        if (!registeredOf[operator]) return false;
        if (epochSet[operator][epoch]) return participatingAtOf[operator][epoch];
        return participatingOf[operator];
    }

    function participatingSince(address operator) external view override returns (uint64) {
        return sinceOf[operator];
    }

    function declaredMbpsAtEpoch(address operator, uint64 epoch) external view override returns (uint256) {
        if (mbpsAtSet[operator][epoch]) return mbpsAtOf[operator][epoch];
        return mbpsOf[operator];
    }

    /// @notice Network capacity for every epoch, unless an epoch-specific
    ///         value is set.
    function setTotalMbps(uint256 mbps) external {
        totalMbps = mbps;
    }

    function setTotalMbpsAt(uint64 epoch, uint256 mbps) external {
        totalMbpsAtSet[epoch] = true;
        totalMbpsAtOf[epoch] = mbps;
    }

    function totalDeclaredMbpsAtEpoch(uint64 epoch) external view override returns (uint256) {
        if (totalMbpsAtSet[epoch]) return totalMbpsAtOf[epoch];
        return totalMbps;
    }
}
