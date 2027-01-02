// SPDX-License-Identifier: MIT
pragma solidity 0.8.28;

import { Test } from "forge-std/Test.sol";
import { IERC20 } from "@openzeppelin/contracts/token/ERC20/IERC20.sol";

import { DeployPaymentPool } from "../../script/DeployPaymentPool.s.sol";
import { ITokenMessengerV2 } from "../../src/interfaces/ICctpV2.sol";

/// @notice The deploy script's read of the local CCTP domain, against Circle's
///         deployed `TokenMessengerV2` on Ethereum and Arbitrum One.
/// @dev    Runs like `CctpSweepForkTest`: `FOUNDRY_PROFILE=fork forge test`.
contract DeployPaymentPoolForkTest is Test, DeployPaymentPool {
    string internal constant ARBITRUM_RPC = "https://arbitrum-one.public.blastapi.io";
    string internal constant ETHEREUM_RPC = "https://eth-mainnet.public.blastapi.io";
    uint256 internal constant ARBITRUM_BLOCK = 538_730_000;
    uint256 internal constant ETHEREUM_BLOCK = 26_759_500;

    /// @dev The same address on the two chains.
    address internal constant MESSENGER = 0x28b5a0e9C621a5BadaA536219b3a228C8168cf5d;
    address internal constant ROUTER = address(0x7001);

    function externalCheckConfig(PoolConfig memory cfg, string memory govManifest)
        external
        view
        returns (string memory)
    {
        return _checkConfig(cfg, address(0xD0), govManifest);
    }

    /// A pool that sweeps to Ethereum is refused on Ethereum and accepted on
    /// Arbitrum One.
    function test_checkConfig_readsTheLocalDomainOfTheDeployedMessenger() public {
        string memory path = "./deployments/test-gov-manifest-fork.json";
        string memory c = vm.serializeAddress("gov-contracts", "FeeRouter", ROUTER);
        vm.serializeUint("gov-root", "chainId", ETHEREUM);
        vm.writeJson(vm.serializeString("gov-root", "contracts", c), path);

        PoolConfig memory cfg = PoolConfig({
            usdc: IERC20(address(0)), // the check does not read it
            tokenMessenger: ITokenMessengerV2(MESSENGER),
            sweepRecipient: ROUTER,
            sweepDomain: 0,
            disputeWindow: 48 hours,
            operatorBps: 9000,
            minDeposit: 0,
            minSweep: 25e6,
            pauser: MESSENGER // any contract
        });

        vm.createSelectFork(vm.envOr("ETHEREUM_RPC_URL", ETHEREUM_RPC), ETHEREUM_BLOCK);
        vm.expectRevert(abi.encodeWithSelector(SweepToLocalDomain.selector, 0));
        this.externalCheckConfig(cfg, path);

        vm.createSelectFork(vm.envOr("ARBITRUM_RPC_URL", ARBITRUM_RPC), ARBITRUM_BLOCK);
        (bool read, uint32 domain) = _localDomain(MESSENGER);
        assertTrue(read, "the messenger answers");
        assertEq(domain, 3, "Arbitrum");
        assertEq(this.externalCheckConfig(cfg, path), "");
        vm.removeFile(path);
    }
}
