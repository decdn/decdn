// SPDX-License-Identifier: MIT
pragma solidity 0.8.28;

import { ERC20 } from "@openzeppelin/contracts/token/ERC20/ERC20.sol";
import { ERC20Burnable } from "@openzeppelin/contracts/token/ERC20/extensions/ERC20Burnable.sol";

/// @title deCDN beta TOKEN
/// @notice The TOKEN of the closed beta. It has no value and moves only
///         inside the beta: from the distributor to a listed operator,
///         between a listed operator and `OperatorRegistry`, and into a burn.
///         Every other transfer reverts.
/// @dev    `OperatorRegistry` takes its token in the constructor, so the beta
///         and production run the same registry bytecode. The registry holds
///         the deposits and burns the TOKEN it charges from its own balance
///         with `burn`, which this contract allows. The distributor lists the
///         beta's operators with `setListed` and names the registry once
///         with `setRegistry`.
contract BetaToken is ERC20, ERC20Burnable {
    /// @notice Genesis supply, equal to the production TOKEN's, so a burn
    ///         share `k` reads the same on both.
    uint256 public constant TOTAL_SUPPLY = 1_000_000_000e18;

    /// @notice The holder of the genesis supply. Lists operators and sends
    ///         them their budgets.
    // forge-lint: disable-next-line(screaming-snake-case-immutable)
    address public immutable distributor;

    /// @notice The `OperatorRegistry` listed operators fund and withdraw
    ///         against. Zero until the distributor sets it.
    address public registry;

    /// @notice Operators the beta admits.
    mapping(address operator => bool) public listed;

    /// @notice The distributor listed or unlisted `operator`.
    event ListedUpdated(address indexed operator, bool listed);
    /// @notice The distributor named the registry.
    event RegistrySet(address indexed registry);

    /// @notice A required address is zero.
    error ZeroAddress();
    /// @notice The caller is not the distributor.
    error NotDistributor();
    /// @notice The registry is already set.
    error RegistryAlreadySet();
    /// @notice The transfer is outside the beta's allowed moves.
    error TransferNotAllowed(address from, address to);

    /// @param distributor_ Receives the whole genesis supply.
    constructor(address distributor_) ERC20("deCDN Beta", "DCDNB") {
        if (distributor_ == address(0)) revert ZeroAddress();
        distributor = distributor_;
        _mint(distributor_, TOTAL_SUPPLY);
    }

    /// @notice List or unlist `operator`. A listed operator receives budgets
    ///         from the distributor and moves TOKEN to and from the registry.
    function setListed(address operator, bool isListed) external {
        if (msg.sender != distributor) revert NotDistributor();
        if (operator == address(0)) revert ZeroAddress();
        listed[operator] = isListed;
        emit ListedUpdated(operator, isListed);
    }

    /// @notice Name the `OperatorRegistry`. Callable once.
    function setRegistry(address registry_) external {
        if (msg.sender != distributor) revert NotDistributor();
        if (registry_ == address(0)) revert ZeroAddress();
        if (registry != address(0)) revert RegistryAlreadySet();
        registry = registry_;
        emit RegistrySet(registry_);
    }

    /// @dev Mint (`from == 0`) and burn (`to == 0`) always pass. A transfer
    ///      passes only from the distributor to a listed operator, from a
    ///      listed operator to the registry, or from the registry to a listed
    ///      operator.
    function _update(address from, address to, uint256 value) internal override {
        if (from != address(0) && to != address(0) && !_allowed(from, to)) {
            revert TransferNotAllowed(from, to);
        }
        super._update(from, to, value);
    }

    function _allowed(address from, address to) internal view returns (bool) {
        address registry_ = registry;
        if (from == distributor) return listed[to];
        if (registry_ == address(0)) return false;
        if (to == registry_) return listed[from];
        if (from == registry_) return listed[to];
        return false;
    }
}
