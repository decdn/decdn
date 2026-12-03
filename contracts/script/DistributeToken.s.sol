// SPDX-License-Identifier: MIT
pragma solidity 0.8.28;

import { Script } from "forge-std/Script.sol";
import { IERC20 } from "@openzeppelin/contracts/token/ERC20/IERC20.sol";
import { SafeERC20 } from "@openzeppelin/contracts/token/ERC20/utils/SafeERC20.sol";
import { BetaToken } from "../src/BetaToken.sol";

/// @title DistributeToken
/// @notice One-time TOKEN distribution to a fixed list of operators for a
///         testnet or the closed beta. Each operator receives one budget: a
///         100 Mbps seat for `EPOCHS` epochs at the launch burn share `K_WAD`,
///         plus `BUFFER_BPS` on top. There are no top-ups.
/// @dev    The budget follows the burn `d × k × totalSupply / 1e18` per epoch
///         (ADR 042 § The burn), read against the token's supply at run time.
///
///         Required env vars:
///           - `TOKEN_ADDRESS`  the TOKEN or `BetaToken`; the sender holds it
///           - `OPERATORS`      comma-separated operator addresses
///           - `K_WAD`          burn share per Mbps per epoch, 18 decimals
///           - `EPOCHS`         epochs the budget covers
///         Optional env vars:
///           - `BUFFER_BPS`     extra share of the budget (default 2500)
///           - `BETA_LIST`      `true` lists each operator on the `BetaToken`
///                              before the transfer (default `false`)
contract DistributeToken is Script {
    using SafeERC20 for IERC20;

    /// @notice The seat the budget pays for.
    uint256 public constant SEAT_MBPS = 100;

    uint256 internal constant DEFAULT_BUFFER_BPS = 2500;
    uint256 internal constant BPS_DENOMINATOR = 10_000;
    uint256 internal constant WAD = 1e18;

    /// @notice The operator list is empty or holds the zero address.
    error BadOperatorList();
    /// @notice `K_WAD` or `EPOCHS` is zero.
    error ZeroParameter();

    function run() external returns (uint256 perOperator) {
        address token = vm.envAddress("TOKEN_ADDRESS");
        address[] memory operators = vm.envAddress("OPERATORS", ",");
        uint256 kWad = vm.envUint("K_WAD");
        uint256 epochs = vm.envUint("EPOCHS");
        uint256 bufferBps = vm.envOr("BUFFER_BPS", DEFAULT_BUFFER_BPS);
        bool betaList = vm.envOr("BETA_LIST", false);

        perOperator = budget(IERC20(token).totalSupply(), kWad, epochs, bufferBps);

        vm.startBroadcast();
        distribute(token, operators, perOperator, betaList);
        vm.stopBroadcast();
    }

    /// @notice One operator's budget: `SEAT_MBPS × kWad × supply / 1e18` per
    ///         epoch, for `epochs` epochs, plus `bufferBps`.
    function budget(uint256 supply, uint256 kWad, uint256 epochs, uint256 bufferBps) public pure returns (uint256) {
        if (kWad == 0 || epochs == 0) revert ZeroParameter();
        uint256 perEpoch = SEAT_MBPS * kWad * supply / WAD;
        return perEpoch * epochs * (BPS_DENOMINATOR + bufferBps) / BPS_DENOMINATOR;
    }

    /// @notice Send `amount` to each operator, listing it first on a
    ///         `BetaToken` when `betaList` is set.
    function distribute(address token, address[] memory operators, uint256 amount, bool betaList) public {
        if (operators.length == 0) revert BadOperatorList();
        for (uint256 i = 0; i < operators.length; i++) {
            address operator = operators[i];
            if (operator == address(0)) revert BadOperatorList();
            if (betaList) BetaToken(token).setListed(operator, true);
            IERC20(token).safeTransfer(operator, amount);
        }
    }
}
