// SPDX-License-Identifier: MIT
pragma solidity 0.8.28;

import { Test } from "forge-std/Test.sol";
import { Vm } from "forge-std/Vm.sol";

import { LoopbackCctp } from "../testnet/LoopbackCctp.sol";
import { CctpSweepReceiver } from "../src/CctpSweepReceiver.sol";
import { PaymentPoolBase } from "../src/PaymentPoolBase.sol";
import { FeeRouter } from "../src/FeeRouter.sol";
import { IFeeRouter } from "../src/interfaces/IFeeRouter.sol";
import { MintableUSDC } from "./mocks/MintableUSDC.sol";

/// @notice A single-chain deployment sweeps through `LoopbackCctp` into the
///         real receiver and router, the way the local anvil e2e does.
contract LoopbackCctpTest is Test {
    function test_sweepLoopsBackIntoFeeRouter() public {
        MintableUSDC usdc = new MintableUSDC();
        LoopbackCctp cctp = new LoopbackCctp(0);
        address operator = address(0xB0B);
        address other = address(0xCAFE);
        address feeRecipient = address(0xD7);
        FeeRouter router = new FeeRouter(usdc, feeRecipient, address(this));
        CctpSweepReceiver receiver = new CctpSweepReceiver(usdc, cctp, address(cctp), IFeeRouter(address(router)));

        // Stand in for PaymentPool.sweep: burn from a pool-like caller.
        address pool = address(0x9001);
        usdc.mint(pool, 40e6);
        vm.startPrank(pool);
        usdc.approve(address(cctp), 40e6);
        bytes32 to = bytes32(uint256(uint160(address(receiver))));
        vm.recordLogs();
        PaymentPoolBase.SweepShare[] memory shares = new PaymentPoolBase.SweepShare[](2);
        shares[0] = PaymentPoolBase.SweepShare({ operator: operator, servedBytes: 777, amount: 32e6 });
        shares[1] = PaymentPoolBase.SweepShare({ operator: other, servedBytes: 333, amount: 8e6 });
        cctp.depositForBurnWithHook(40e6, 0, to, address(usdc), to, 0, 2000, abi.encode(shares));
        vm.stopPrank();

        Vm.Log[] memory logs = vm.getRecordedLogs();
        bytes memory message = abi.decode(logs[logs.length - 1].data, (bytes));
        receiver.receiveSweep(message, hex"01");

        assertEq(usdc.balanceOf(feeRecipient), 40e6, "fee recipient takes the sweep");
        assertEq(usdc.balanceOf(operator), 0, "operator paid on the payment chain");
        assertEq(usdc.balanceOf(address(router)), 0, "router holds nothing");
        vm.expectRevert("Nonce already used");
        receiver.receiveSweep(message, hex"01");
    }
}
