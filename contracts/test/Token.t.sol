// SPDX-License-Identifier: MIT
pragma solidity 0.8.28;

import { Test } from "forge-std/Test.sol";
import { Token } from "../src/Token.sol";

contract TokenTest is Test {
    Token internal token;
    address internal holder;

    function setUp() public {
        holder = makeAddr("holder");
        token = new Token(holder);
    }

    // -----------------------------------------------------------------
    // Construction
    // -----------------------------------------------------------------

    function test_constructor_mintsFullSupplyToHolder() public view {
        assertEq(token.totalSupply(), 1_000_000_000e18);
        assertEq(token.balanceOf(holder), 1_000_000_000e18);
    }

    function test_constructor_metadata() public view {
        assertEq(token.name(), "deCDN");
        assertEq(token.symbol(), "DCDN");
        assertEq(token.decimals(), 18);
    }

    function test_constructor_revertsOnZeroInitialHolder() public {
        vm.expectRevert(Token.ZeroInitialHolder.selector);
        new Token(address(0));
    }

    // -----------------------------------------------------------------
    // No mint path post-genesis — the audit guarantee that supply never
    // grows depends on `mint` not existing as a public function. A
    // low-level call with the canonical `mint(address,uint256)` selector
    // must revert (no fallback), and totalSupply must stay constant.
    // -----------------------------------------------------------------

    function test_noMintFunctionExposed() public {
        (bool ok,) = address(token).call(abi.encodeWithSignature("mint(address,uint256)", holder, 1e18));
        assertFalse(ok, "mint must not exist on Token");
        assertEq(token.totalSupply(), 1_000_000_000e18, "supply unchanged");
    }

    // -----------------------------------------------------------------
    // Burn: the only way the supply changes, and it only falls.
    // -----------------------------------------------------------------

    function test_burn_lowersSupplyAndBalance() public {
        vm.prank(holder);
        token.burn(100e18);
        assertEq(token.totalSupply(), 1_000_000_000e18 - 100e18, "supply falls");
        assertEq(token.balanceOf(holder), 1_000_000_000e18 - 100e18, "balance falls");
        assertEq(token.TOTAL_SUPPLY(), 1_000_000_000e18, "genesis constant unchanged");
    }

    function test_burnFrom_spendsAllowance() public {
        address spender = makeAddr("spender");
        vm.prank(holder);
        token.approve(spender, 300e18);
        vm.prank(spender);
        token.burnFrom(holder, 200e18);
        assertEq(token.totalSupply(), 1_000_000_000e18 - 200e18, "supply falls");
        assertEq(token.balanceOf(holder), 1_000_000_000e18 - 200e18, "holder debited");
        assertEq(token.allowance(holder, spender), 100e18, "allowance spent");
    }

    function test_burnFrom_revertsWithoutAllowance() public {
        address spender = makeAddr("spender");
        vm.prank(spender);
        vm.expectRevert(
            abi.encodeWithSignature("ERC20InsufficientAllowance(address,uint256,uint256)", spender, 0, 1e18)
        );
        token.burnFrom(holder, 1e18);
    }

    function test_burn_revertsAboveBalance() public {
        address poor = makeAddr("poor");
        vm.prank(poor);
        vm.expectRevert(abi.encodeWithSignature("ERC20InsufficientBalance(address,uint256,uint256)", poor, 0, 1));
        token.burn(1);
    }

    /// A burn lowers the supply for good: a fresh token still mints exactly
    /// the genesis supply, and nothing mints it back.
    function test_burn_supplyNeverReturns() public {
        vm.prank(holder);
        token.burn(1_000_000_000e18);
        assertEq(token.totalSupply(), 0);
        (bool ok,) = address(token).call(abi.encodeWithSignature("mint(address,uint256)", holder, 1e18));
        assertFalse(ok, "no mint");
        assertEq(token.totalSupply(), 0);
        assertEq(new Token(holder).totalSupply(), 1_000_000_000e18, "genesis still 1B");
    }

    // -----------------------------------------------------------------
    // ERC20Votes is intentionally not inherited (see Token.sol NatSpec).
    // Locked here so a future contributor doesn't silently re-add it:
    // `delegate`, `getVotes`, `getPastVotes`, `delegates` must not exist
    // on the public surface. Each selector probe via low-level call.
    // -----------------------------------------------------------------

    function test_noVotesSurfaceExposed() public {
        bytes[5] memory probes = [
            abi.encodeWithSignature("delegate(address)", holder),
            abi.encodeWithSignature("getVotes(address)", holder),
            abi.encodeWithSignature("getPastVotes(address,uint256)", holder, 0),
            abi.encodeWithSignature("delegates(address)", holder),
            abi.encodeWithSignature("getPastTotalSupply(uint256)", 0)
        ];
        for (uint256 i = 0; i < probes.length; i++) {
            (bool ok,) = address(token).call(probes[i]);
            assertFalse(ok, "ERC20Votes surface must not exist on Token");
        }
    }
}
