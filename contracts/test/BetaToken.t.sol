// SPDX-License-Identifier: MIT
pragma solidity 0.8.28;

import { Test } from "forge-std/Test.sol";
import { IERC20 } from "@openzeppelin/contracts/token/ERC20/IERC20.sol";

import { BetaToken } from "../src/BetaToken.sol";
import { OperatorRegistry } from "../src/OperatorRegistry.sol";
import { IEd25519Verifier } from "../src/interfaces/IEd25519Verifier.sol";
import { MockEd25519Verifier } from "./mocks/MockEd25519Verifier.sol";

contract BetaTokenTest is Test {
    BetaToken internal beta;

    address internal distributor = makeAddr("distributor");
    address internal registry = makeAddr("registry");
    address internal opA = makeAddr("opA");
    address internal opB = makeAddr("opB");
    address internal outsider = makeAddr("outsider");

    uint256 internal constant SUPPLY = 1_000_000_000e18;

    event ListedUpdated(address indexed operator, bool listed);
    event RegistrySet(address indexed registry);

    function setUp() public {
        beta = new BetaToken(distributor);
        vm.startPrank(distributor);
        beta.setListed(opA, true);
        beta.setListed(opB, true);
        vm.stopPrank();
    }

    function _send(address from, address to, uint256 amount) internal {
        vm.prank(from);
        beta.transfer(to, amount);
    }

    function _expectNotAllowed(address from, address to) internal {
        vm.expectRevert(abi.encodeWithSelector(BetaToken.TransferNotAllowed.selector, from, to));
    }

    function _setRegistry() internal {
        vm.prank(distributor);
        beta.setRegistry(registry);
    }

    // -----------------------------------------------------------------
    // Construction
    // -----------------------------------------------------------------

    function test_constructor_mintsGenesisToDistributor() public view {
        assertEq(beta.totalSupply(), SUPPLY);
        assertEq(beta.TOTAL_SUPPLY(), SUPPLY);
        assertEq(beta.balanceOf(distributor), SUPPLY);
        assertEq(beta.distributor(), distributor);
        assertEq(beta.registry(), address(0));
        assertEq(beta.decimals(), 18);
    }

    function test_constructor_revertsOnZeroDistributor() public {
        vm.expectRevert(BetaToken.ZeroAddress.selector);
        new BetaToken(address(0));
    }

    // -----------------------------------------------------------------
    // Listing and the registry pointer
    // -----------------------------------------------------------------

    function test_setListed_onlyDistributor() public {
        vm.prank(opA);
        vm.expectRevert(BetaToken.NotDistributor.selector);
        beta.setListed(outsider, true);
    }

    function test_setListed_rejectsZero() public {
        vm.prank(distributor);
        vm.expectRevert(BetaToken.ZeroAddress.selector);
        beta.setListed(address(0), true);
    }

    function test_setListed_emitsAndUnlists() public {
        vm.expectEmit(true, false, false, true, address(beta));
        emit ListedUpdated(opA, false);
        vm.prank(distributor);
        beta.setListed(opA, false);
        assertFalse(beta.listed(opA));
    }

    function test_setRegistry_once() public {
        vm.expectEmit(true, false, false, false, address(beta));
        emit RegistrySet(registry);
        _setRegistry();
        assertEq(beta.registry(), registry);

        vm.prank(distributor);
        vm.expectRevert(BetaToken.RegistryAlreadySet.selector);
        beta.setRegistry(makeAddr("other"));
    }

    function test_setRegistry_onlyDistributor() public {
        vm.prank(opA);
        vm.expectRevert(BetaToken.NotDistributor.selector);
        beta.setRegistry(registry);
    }

    function test_setRegistry_rejectsZero() public {
        vm.prank(distributor);
        vm.expectRevert(BetaToken.ZeroAddress.selector);
        beta.setRegistry(address(0));
    }

    // -----------------------------------------------------------------
    // Transfer rules
    // -----------------------------------------------------------------

    function test_transfer_distributorToListed() public {
        _send(distributor, opA, 100e18);
        assertEq(beta.balanceOf(opA), 100e18);
    }

    function test_transfer_distributorToUnlistedReverts() public {
        vm.prank(distributor);
        _expectNotAllowed(distributor, outsider);
        beta.transfer(outsider, 1);
    }

    function test_transfer_distributorToRegistryReverts() public {
        _setRegistry();
        vm.prank(distributor);
        _expectNotAllowed(distributor, registry);
        beta.transfer(registry, 1);
    }

    function test_transfer_listedToRegistryAndBack() public {
        _setRegistry();
        _send(distributor, opA, 100e18);
        _send(opA, registry, 60e18);
        assertEq(beta.balanceOf(registry), 60e18);
        _send(registry, opA, 10e18);
        assertEq(beta.balanceOf(opA), 50e18);
    }

    function test_transfer_registryToUnlistedReverts() public {
        _setRegistry();
        _send(distributor, opA, 100e18);
        _send(opA, registry, 100e18);
        vm.prank(registry);
        _expectNotAllowed(registry, outsider);
        beta.transfer(outsider, 1);
    }

    function test_transfer_unlistedToRegistryReverts() public {
        _setRegistry();
        _send(distributor, opA, 100e18);
        vm.prank(distributor);
        beta.setListed(opA, false);
        vm.prank(opA);
        _expectNotAllowed(opA, registry);
        beta.transfer(registry, 1);
    }

    function test_transfer_listedToListedReverts() public {
        _setRegistry();
        _send(distributor, opA, 100e18);
        vm.prank(opA);
        _expectNotAllowed(opA, opB);
        beta.transfer(opB, 1);
    }

    function test_transfer_listedToDistributorReverts() public {
        _send(distributor, opA, 100e18);
        vm.prank(opA);
        _expectNotAllowed(opA, distributor);
        beta.transfer(distributor, 1);
    }

    function test_transfer_listedToRegistryBeforeSetRegistryReverts() public {
        _send(distributor, opA, 100e18);
        vm.prank(opA);
        _expectNotAllowed(opA, registry);
        beta.transfer(registry, 1);
    }

    function test_transferFrom_followsTheSameRules() public {
        _setRegistry();
        _send(distributor, opA, 100e18);
        vm.prank(opA);
        beta.approve(outsider, type(uint256).max);

        vm.prank(outsider);
        beta.transferFrom(opA, registry, 10e18);
        assertEq(beta.balanceOf(registry), 10e18, "listed to registry through a spender");

        vm.prank(outsider);
        _expectNotAllowed(opA, outsider);
        beta.transferFrom(opA, outsider, 1);
    }

    // -----------------------------------------------------------------
    // Burn
    // -----------------------------------------------------------------

    function test_burn_alwaysPasses() public {
        _send(distributor, opA, 100e18);

        vm.prank(distributor);
        beta.burn(1e18);
        vm.prank(opA);
        beta.burn(1e18);

        // An unlisted holder burns too.
        vm.prank(distributor);
        beta.setListed(opA, false);
        vm.prank(opA);
        beta.burn(1e18);

        assertEq(beta.totalSupply(), SUPPLY - 3e18);
        assertEq(beta.balanceOf(opA), 98e18);
    }

    function test_burnFrom_passes() public {
        _send(distributor, opA, 100e18);
        vm.prank(opA);
        beta.approve(outsider, 5e18);
        vm.prank(outsider);
        beta.burnFrom(opA, 5e18);
        assertEq(beta.totalSupply(), SUPPLY - 5e18);
    }

    // -----------------------------------------------------------------
    // End to end against the real OperatorRegistry
    // -----------------------------------------------------------------

    /// A listed operator registers, funds its deposit in beta TOKEN, pays the
    /// burn for each epoch of its run, and withdraws the rest to itself.
    function test_e2e_fundSettleBurnWithdraw() public {
        uint64 epochLength = 7 days;
        vm.warp(uint256(epochLength) * 100 + 1);

        MockEd25519Verifier verifier = new MockEd25519Verifier();
        bytes32 terms = keccak256("terms");
        // k = 1e-9: with a 1B supply one Mbps burns 1 TOKEN per epoch.
        OperatorRegistry reg = new OperatorRegistry(
            IERC20(address(beta)), IEd25519Verifier(address(verifier)), address(this), 1e9, 1 hours, 256, terms
        );

        vm.prank(distributor);
        beta.setRegistry(address(reg));
        _send(distributor, opA, 1000e18);

        vm.startPrank(opA);
        reg.registerNode(keccak256("node-a"), hex"01", "eu", terms, hex"00");
        assertTrue(reg.isRegistered(opA), "registered with no deposit");
        beta.approve(address(reg), type(uint256).max);
        reg.fund(opA, 1000e18);
        vm.stopPrank();

        uint64 joinEpoch = uint64(block.timestamp / epochLength);
        assertEq(beta.balanceOf(address(reg)), 1000e18, "deposit held by the registry");
        assertTrue(reg.isParticipating(opA, joinEpoch + 1), "joins next epoch");
        assertEq(reg.currentRate(), 1e18, "1 TOKEN per Mbps per epoch");

        // Three epochs of a 100 Mbps seat burn 300 TOKEN.
        vm.warp(block.timestamp + 3 * uint256(epochLength));
        vm.prank(opA);
        reg.withdraw(type(uint256).max, opA);

        assertEq(beta.totalSupply(), SUPPLY - 300e18, "settle burns the charge");
        assertEq(beta.balanceOf(opA), 700e18, "the rest returns to the operator");
        assertEq(beta.balanceOf(address(reg)), 0, "registry keeps nothing");
    }

    /// The registry pays a withdrawal only to a listed address: a withdrawal
    /// to an outsider reverts in the token and leaves the deposit in place.
    function test_e2e_withdrawToUnlistedReverts() public {
        vm.warp(7 days * 100 + 1);
        MockEd25519Verifier verifier = new MockEd25519Verifier();
        bytes32 terms = keccak256("terms");
        OperatorRegistry reg = new OperatorRegistry(
            IERC20(address(beta)), IEd25519Verifier(address(verifier)), address(this), 1e9, 1 hours, 256, terms
        );
        vm.prank(distributor);
        beta.setRegistry(address(reg));
        _send(distributor, opA, 50e18);

        vm.startPrank(opA);
        beta.approve(address(reg), type(uint256).max);
        reg.fund(opA, 50e18);
        vm.expectRevert(abi.encodeWithSelector(BetaToken.TransferNotAllowed.selector, address(reg), outsider));
        reg.withdraw(10e18, outsider);
        reg.withdraw(10e18, opA);
        vm.stopPrank();
        assertEq(beta.balanceOf(opA), 10e18);
    }
}
