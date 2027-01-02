// SPDX-License-Identifier: MIT
pragma solidity 0.8.28;

import { Test } from "forge-std/Test.sol";
import { ERC20 } from "@openzeppelin/contracts/token/ERC20/ERC20.sol";
import { IERC20 } from "@openzeppelin/contracts/token/ERC20/IERC20.sol";
import { IAccessControl } from "@openzeppelin/contracts/access/IAccessControl.sol";
import { Pausable } from "@openzeppelin/contracts/utils/Pausable.sol";

import { FeeRouter } from "../src/FeeRouter.sol";
import { GovernedAccessControl } from "../src/GovernedAccessControl.sol";
import { SunsettingPausable } from "../src/SunsettingPausable.sol";

/// @dev Six-decimal USDC stand-in.
contract TestUSDC is ERC20 {
    constructor() ERC20("USDC", "USDC") {
        _mint(msg.sender, 1_000_000_000e6);
    }

    function decimals() public pure override returns (uint8) {
        return 6;
    }
}

contract FeeRouterTest is Test {
    TestUSDC internal usdc;
    FeeRouter internal router;

    address internal admin = address(0xA11CE);
    address internal stranger = address(0xB0B);
    address internal recipient = address(0xD7);
    address internal gov = address(0x60F);

    event Forwarded(address indexed recipient, uint256 amount);
    event FeeRecipientUpdated(address indexed oldAddr, address indexed newAddr);

    function setUp() public {
        usdc = new TestUSDC();
        router = new FeeRouter(IERC20(address(usdc)), recipient, admin);
        // `admin` plays the foundation. `gov` holds `GOVERNANCE_ROLE` only.
        vm.startPrank(admin);
        router.grantRole(router.FOUNDATION_ROLE(), admin);
        router.grantRole(router.GOVERNANCE_ROLE(), gov);
        vm.stopPrank();
    }

    /// @dev USDC arrives the way a bridge mint does: with no call to the router.
    function _arrive(uint256 amount) internal {
        usdc.transfer(address(router), amount);
    }

    function _forward() internal {
        vm.prank(stranger);
        router.forward();
    }

    function _expectMissingRole(address caller, bytes32 role) internal {
        vm.expectRevert(abi.encodeWithSelector(IAccessControl.AccessControlUnauthorizedAccount.selector, caller, role));
    }

    // -----------------------------------------------------------------
    // Constructor
    // -----------------------------------------------------------------

    function test_constructor_storesWiring() public view {
        assertEq(address(router.usdc()), address(usdc));
        assertEq(router.feeRecipient(), recipient);
        assertTrue(router.hasRole(router.GOVERNANCE_ROLE(), admin));
        assertTrue(router.hasRole(router.DEFAULT_ADMIN_ROLE(), admin));
    }

    function test_constructor_revertsOnZeroAddresses() public {
        IERC20 token = IERC20(address(usdc));
        vm.expectRevert(FeeRouter.ZeroAddress.selector);
        new FeeRouter(IERC20(address(0)), recipient, admin);
        vm.expectRevert(FeeRouter.ZeroAddress.selector);
        new FeeRouter(token, address(0), admin);
        vm.expectRevert(FeeRouter.ZeroAddress.selector);
        new FeeRouter(token, recipient, address(0));
    }

    // -----------------------------------------------------------------
    // forward
    // -----------------------------------------------------------------

    function test_forward_anyCallerPaysTheWholeBalanceToTheRecipient() public {
        _arrive(100e6);
        _forward();
        assertEq(usdc.balanceOf(recipient), 100e6, "recipient paid");
        assertEq(usdc.balanceOf(address(router)), 0, "router is empty");
        assertEq(usdc.balanceOf(stranger), 0, "caller gets nothing");
    }

    function test_forward_dustLandsAtRecipient() public {
        _arrive(1);
        _forward();
        assertEq(usdc.balanceOf(recipient), 1);
        assertEq(usdc.balanceOf(address(router)), 0);
    }

    function test_forward_paysSeveralArrivalsAtOnce() public {
        _arrive(25e6);
        _arrive(40_000_001);
        _arrive(3);
        _forward();
        assertEq(usdc.balanceOf(recipient), 65_000_004);
    }

    function test_forward_emitsForwarded() public {
        _arrive(7e6);
        vm.expectEmit(true, false, false, true, address(router));
        emit Forwarded(recipient, 7e6);
        _forward();
    }

    function test_forward_revertsOnZeroBalance() public {
        vm.expectRevert(FeeRouter.ZeroAmount.selector);
        router.forward();

        _arrive(1e6);
        _forward();
        vm.expectRevert(FeeRouter.ZeroAmount.selector);
        router.forward();
    }

    /// USDC still arrives while the router is paused, and waits for the unpause.
    function test_forward_waitsOutAPause() public {
        bytes32 pauserRole = router.PAUSER_ROLE();
        vm.startPrank(admin);
        router.grantRole(pauserRole, admin);
        router.pause();
        vm.stopPrank();

        _arrive(1e6);
        vm.expectRevert(Pausable.EnforcedPause.selector);
        router.forward();
        assertEq(usdc.balanceOf(address(router)), 1e6, "held");

        vm.prank(admin);
        router.unpause();
        _forward();
        assertEq(usdc.balanceOf(recipient), 1e6);
    }

    // -----------------------------------------------------------------
    // setFeeRecipient
    // -----------------------------------------------------------------

    function test_setFeeRecipient_redirectsTheUnforwardedBalance() public {
        address next = address(0xFEE);
        _arrive(5e6);
        vm.expectEmit(true, true, false, false, address(router));
        emit FeeRecipientUpdated(recipient, next);
        vm.prank(admin);
        router.setFeeRecipient(next);
        assertEq(router.feeRecipient(), next);

        _forward();
        assertEq(usdc.balanceOf(next), 5e6, "new recipient paid");
        assertEq(usdc.balanceOf(recipient), 0, "old recipient unpaid");
    }

    function test_setFeeRecipient_rejectsZero() public {
        vm.prank(admin);
        vm.expectRevert(FeeRouter.ZeroAddress.selector);
        router.setFeeRecipient(address(0));
    }

    /// The governance caller (the Timelock) cannot name itself: an ordinary
    /// proposal could spend fees it held.
    function test_setFeeRecipient_rejectsCaller() public {
        vm.prank(admin);
        vm.expectRevert(abi.encodeWithSelector(FeeRouter.RecipientIsGovernance.selector, admin));
        router.setFeeRecipient(admin);
    }

    function test_setFeeRecipient_revertsWithoutRole() public {
        bytes32 govRole = router.GOVERNANCE_ROLE();
        _expectMissingRole(stranger, govRole);
        vm.prank(stranger);
        router.setFeeRecipient(address(0x9999));
    }

    // -----------------------------------------------------------------
    // Pause
    // -----------------------------------------------------------------

    function test_pause_revertsAfterSunset() public {
        bytes32 pauserRole = router.PAUSER_ROLE();
        vm.prank(admin);
        router.grantRole(pauserRole, admin);

        vm.warp(block.timestamp + 366 days);
        vm.prank(admin);
        vm.expectRevert(SunsettingPausable.PauseExpired.selector);
        router.pause();
    }

    function test_pause_revertsWithoutRole() public {
        _expectMissingRole(stranger, router.PAUSER_ROLE());
        vm.prank(stranger);
        router.pause();
    }

    function test_unpause_revertsWithoutRole() public {
        _expectMissingRole(stranger, router.PAUSER_ROLE());
        vm.prank(stranger);
        router.unpause();
    }

    function test_pauserRole_isAdministeredByFoundation() public {
        assertEq(router.getRoleAdmin(router.PAUSER_ROLE()), router.FOUNDATION_ROLE());
        assertEq(router.getRoleAdmin(router.FOUNDATION_ROLE()), router.GOVERNANCE_ROLE());

        bytes32 pauserRole = router.PAUSER_ROLE();
        _expectMissingRole(gov, router.FOUNDATION_ROLE());
        vm.prank(gov);
        router.grantRole(pauserRole, gov);
    }

    /// The foundation cannot set its own payee: `setFeeRecipient` needs
    /// `GOVERNANCE_ROLE`.
    function test_setFeeRecipient_foundationOnlyDenied() public {
        address foundation = address(0xF0F0);
        bytes32 foundationRole = router.FOUNDATION_ROLE();
        vm.prank(admin);
        router.grantRole(foundationRole, foundation);
        _expectMissingRole(foundation, router.GOVERNANCE_ROLE());
        vm.prank(foundation);
        router.setFeeRecipient(foundation);
    }

    function test_renounceRole_governanceRoleReverts() public {
        bytes32 govRole = router.GOVERNANCE_ROLE();
        vm.prank(admin);
        vm.expectRevert(GovernedAccessControl.GovernanceRoleNotRenounceable.selector);
        router.renounceRole(govRole, admin);
        assertTrue(router.hasRole(govRole, admin), "admin keeps governance");
    }
}
