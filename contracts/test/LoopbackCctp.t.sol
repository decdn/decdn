// SPDX-License-Identifier: MIT
pragma solidity 0.8.28;

import { Test } from "forge-std/Test.sol";
import { Vm } from "forge-std/Vm.sol";

import { LoopbackCctp } from "../testnet/LoopbackCctp.sol";
import { FeeRouter } from "../src/FeeRouter.sol";
import { MintableUSDC } from "./mocks/MintableUSDC.sol";

/// @notice A single-chain deployment sweeps through `LoopbackCctp` into the
///         real router, the way the local anvil e2e does.
contract LoopbackCctpTest is Test {
    function test_sweepLoopsBackIntoFeeRouter() public {
        MintableUSDC usdc = new MintableUSDC();
        LoopbackCctp cctp = new LoopbackCctp(0);
        address feeRecipient = address(0xD7);
        FeeRouter router = new FeeRouter(usdc, feeRecipient, address(this));

        // Stand in for PaymentPool.sweep: burn from a pool-like caller.
        address pool = address(0x9001);
        usdc.mint(pool, 40e6);
        vm.startPrank(pool);
        usdc.approve(address(cctp), 40e6);
        vm.recordLogs();
        cctp.depositForBurn(40e6, 0, bytes32(uint256(uint160(address(router)))), address(usdc), bytes32(0), 0, 2000);
        vm.stopPrank();

        Vm.Log[] memory logs = vm.getRecordedLogs();
        bytes memory message = abi.decode(logs[logs.length - 1].data, (bytes));
        assertEq(message.length, 148 + 228, "no hook data");
        assertTrue(cctp.receiveMessage(message, hex"01"));
        assertEq(usdc.balanceOf(address(router)), 40e6, "the router holds the sweep");
        router.forward();

        assertEq(usdc.balanceOf(feeRecipient), 40e6, "fee recipient takes the sweep");
        assertEq(usdc.balanceOf(address(router)), 0, "router is empty");
        vm.expectRevert("Nonce already used");
        cctp.receiveMessage(message, hex"01");
    }
}
