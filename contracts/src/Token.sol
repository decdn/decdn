// SPDX-License-Identifier: MIT
pragma solidity 0.8.28;

import { ERC20 } from "@openzeppelin/contracts/token/ERC20/ERC20.sol";
import { ERC20Burnable } from "@openzeppelin/contracts/token/ERC20/extensions/ERC20Burnable.sol";
import { ERC20Permit } from "@openzeppelin/contracts/token/ERC20/extensions/ERC20Permit.sol";

/// @title deCDN TOKEN
/// @notice Fixed-genesis (1B) ERC20 with permit and burn. The constructor
///         mints the entire supply to `initialHolder`. No mint is reachable
///         after construction, so the total supply only falls: operators burn
///         TOKEN from their `OperatorRegistry` deposits each epoch
///         (ADR 042 § The burn).
/// @dev    Composition per ADR 016 § Contract Inventory:
///           - `ERC20`: base.
///           - `ERC20Burnable`: `burn` / `burnFrom`. `OperatorRegistry` burns
///             the TOKEN it charges from its own balance with `burn`.
///           - `ERC20Permit`: EIP-2612 gasless approvals. Available to
///             holders; `OperatorRegistry.fund` takes a plain
///             `safeTransferFrom` against a prior `approve`.
///
///         `ERC20Votes` is intentionally omitted. Governance vote weight is
///         sourced from `FeeRouter.bytesInWindow` per ADR 036 § Formula,
///         not from raw-TOKEN checkpoints.
///
///         Audit checklist (this contract is intentionally tiny):
///           1. The genesis supply is exactly `1_000_000_000e18`, minted once
///              in the constructor (no `_mint` reachable post-construction).
///           2. `initialHolder` receives the full supply atomically.
///           3. `totalSupply` changes only through a burn.
contract Token is ERC20, ERC20Burnable, ERC20Permit {
    /// @notice Genesis supply: 1,000,000,000 TOKEN at 18 decimals.
    /// @dev    Sized per ADR 026 § Supply and distribution. Hard-coded as a
    ///         constant so the audit guarantee "genesis supply is exactly 1B"
    ///         is enforced at compile time.
    uint256 public constant TOTAL_SUPPLY = 1_000_000_000e18;

    /// @notice Thrown when the constructor is called with `initialHolder == address(0)`.
    /// @dev    A zero recipient would lock the entire supply at the burn address
    ///         and brick the network before launch.
    error ZeroInitialHolder();

    /// @param initialHolder Recipient of the entire 1B genesis supply. See
    ///                      ADR 016 § Deployment Order.
    constructor(address initialHolder) ERC20("deCDN", "DCDN") ERC20Permit("deCDN") {
        if (initialHolder == address(0)) revert ZeroInitialHolder();
        _mint(initialHolder, TOTAL_SUPPLY);
    }
}
