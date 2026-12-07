// SPDX-License-Identifier: MIT
pragma solidity 0.8.28;

import { Test } from "forge-std/Test.sol";

import { IAccessControl } from "@openzeppelin/contracts/access/IAccessControl.sol";

import { ContentBlacklist } from "../src/ContentBlacklist.sol";
import { GovernedAccessControl } from "../src/GovernedAccessControl.sol";

/// @title ContentBlacklist tests
/// @notice ADR 011 § Regional notice lists: body authority per region, tag
///         add/remove semantics, body registration rules, and the paging of
///         `tags` and the mutation ledger.
contract ContentBlacklistTest is Test {
    ContentBlacklist internal blacklist;

    address internal admin = address(0xA11CE);
    address internal usBody = address(0xDE);
    address internal euBody = address(0xDF);
    address internal stranger = address(0xF1);
    address internal gov = address(0x60F);
    bytes32 internal constant FOUNDATION_ROLE = keccak256("FOUNDATION_ROLE");

    bytes32 internal constant REGION_US = bytes32("US");
    bytes32 internal constant REGION_EU = bytes32("EU");
    bytes32 internal constant REGION_JP = bytes32("JP");
    bytes32 internal constant TAG_A = bytes32(uint256(0xA));
    bytes32 internal constant TAG_B = bytes32(uint256(0xB));
    bytes32 internal constant TAG_C = bytes32(uint256(0xC));
    bytes32 internal constant NOTICE = keccak256("notice 1");

    function setUp() public {
        vm.warp(1_000_000);
        blacklist = new ContentBlacklist(admin);
        vm.startPrank(admin);
        // `admin` plays the foundation. `gov` holds `GOVERNANCE_ROLE` only.
        blacklist.grantRole(FOUNDATION_ROLE, admin);
        blacklist.grantRole(blacklist.GOVERNANCE_ROLE(), gov);
        blacklist.registerRegionalBody(REGION_US, usBody);
        blacklist.registerRegionalBody(REGION_EU, euBody);
        vm.stopPrank();
    }

    // -----------------------------------------------------------------
    // Constructor
    // -----------------------------------------------------------------

    function test_constructor_grantsAdminAndGovernance() public view {
        assertTrue(blacklist.hasRole(blacklist.DEFAULT_ADMIN_ROLE(), admin));
        assertTrue(blacklist.hasRole(blacklist.GOVERNANCE_ROLE(), admin));
    }

    function test_constructor_zeroAdmin_reverts() public {
        vm.expectRevert(ContentBlacklist.ZeroAddress.selector);
        new ContentBlacklist(address(0));
    }

    // -----------------------------------------------------------------
    // Body authority
    // -----------------------------------------------------------------

    function test_addTag_byRegionBody_listsTagAndEmits() public {
        vm.expectEmit(true, true, false, true, address(blacklist));
        emit ContentBlacklist.TagAdded(REGION_US, TAG_A, NOTICE);
        vm.prank(usBody);
        blacklist.addTag(REGION_US, TAG_A, NOTICE);

        assertTrue(blacklist.isTagged(REGION_US, TAG_A));
        assertFalse(blacklist.isTagged(REGION_EU, TAG_A));
        assertEq(blacklist.tagCount(REGION_US), 1);
    }

    function test_addTag_otherRegionBody_reverts() public {
        vm.prank(euBody);
        vm.expectRevert(abi.encodeWithSelector(ContentBlacklist.NotRegionalBodyFor.selector, REGION_US, euBody));
        blacklist.addTag(REGION_US, TAG_A, NOTICE);
    }

    function test_addTag_governance_reverts() public {
        vm.prank(admin);
        vm.expectRevert(abi.encodeWithSelector(ContentBlacklist.NotRegionalBodyFor.selector, REGION_US, admin));
        blacklist.addTag(REGION_US, TAG_A, NOTICE);
    }

    function test_addTag_stranger_reverts() public {
        vm.prank(stranger);
        vm.expectRevert(abi.encodeWithSelector(ContentBlacklist.NotRegionalBodyFor.selector, REGION_US, stranger));
        blacklist.addTag(REGION_US, TAG_A, NOTICE);
    }

    /// @notice The zero region has no body, so a caller can never match it,
    ///         not even `address(0)`.
    function test_addTag_zeroRegion_reverts() public {
        vm.prank(address(0));
        vm.expectRevert(abi.encodeWithSelector(ContentBlacklist.NotRegionalBodyFor.selector, bytes32(0), address(0)));
        blacklist.addTag(bytes32(0), TAG_A, NOTICE);
    }

    /// @notice A region with no registered body rejects every caller with a
    ///         key, including the body of another region.
    function test_addTag_unregisteredRegion_reverts() public {
        vm.prank(usBody);
        vm.expectRevert(abi.encodeWithSelector(ContentBlacklist.NotRegionalBodyFor.selector, REGION_JP, usBody));
        blacklist.addTag(REGION_JP, TAG_A, NOTICE);
    }

    function test_removeTag_otherRegionBody_reverts() public {
        _add(usBody, REGION_US, TAG_A);
        vm.prank(euBody);
        vm.expectRevert(abi.encodeWithSelector(ContentBlacklist.NotRegionalBodyFor.selector, REGION_US, euBody));
        blacklist.removeTag(REGION_US, TAG_A);
    }

    function test_removeTag_governance_reverts() public {
        _add(usBody, REGION_US, TAG_A);
        vm.prank(admin);
        vm.expectRevert(abi.encodeWithSelector(ContentBlacklist.NotRegionalBodyFor.selector, REGION_US, admin));
        blacklist.removeTag(REGION_US, TAG_A);
    }

    // -----------------------------------------------------------------
    // Add / remove semantics
    // -----------------------------------------------------------------

    function test_addTag_zeroTag_reverts() public {
        vm.prank(usBody);
        vm.expectRevert(ContentBlacklist.ZeroTag.selector);
        blacklist.addTag(REGION_US, bytes32(0), NOTICE);
    }

    function test_addTag_zeroNoticeDigest_reverts() public {
        vm.prank(usBody);
        vm.expectRevert(ContentBlacklist.ZeroNoticeDigest.selector);
        blacklist.addTag(REGION_US, TAG_A, bytes32(0));
    }

    /// @notice Re-adding a listed tag emits `TagAdded` with the new notice and
    ///         appends no ledger record.
    function test_addTag_reAdd_emitsWithoutLedgerRecord() public {
        _add(usBody, REGION_US, TAG_A);
        uint256 countBefore = blacklist.mutationCount();

        bytes32 notice2 = keccak256("notice 2");
        vm.expectEmit(true, true, false, true, address(blacklist));
        emit ContentBlacklist.TagAdded(REGION_US, TAG_A, notice2);
        vm.prank(usBody);
        blacklist.addTag(REGION_US, TAG_A, notice2);

        assertEq(blacklist.mutationCount(), countBefore);
        assertEq(blacklist.tagCount(REGION_US), 1);
    }

    function test_removeTag_unlistsTagAndEmits() public {
        _add(usBody, REGION_US, TAG_A);

        vm.expectEmit(true, true, false, false, address(blacklist));
        emit ContentBlacklist.TagRemoved(REGION_US, TAG_A);
        vm.prank(usBody);
        blacklist.removeTag(REGION_US, TAG_A);

        assertFalse(blacklist.isTagged(REGION_US, TAG_A));
        assertEq(blacklist.tagCount(REGION_US), 0);
    }

    function test_removeTag_notListed_reverts() public {
        vm.prank(usBody);
        vm.expectRevert(abi.encodeWithSelector(ContentBlacklist.TagNotListed.selector, REGION_US, TAG_A));
        blacklist.removeTag(REGION_US, TAG_A);
    }

    /// @notice A tag listed in another region is not listed in this one.
    function test_removeTag_listedOnlyInOtherRegion_reverts() public {
        _add(euBody, REGION_EU, TAG_A);
        vm.prank(usBody);
        vm.expectRevert(abi.encodeWithSelector(ContentBlacklist.TagNotListed.selector, REGION_US, TAG_A));
        blacklist.removeTag(REGION_US, TAG_A);
    }

    // -----------------------------------------------------------------
    // Body registration
    // -----------------------------------------------------------------

    function test_registerRegionalBody_bindsBothWaysAndEmits() public {
        address jpBody = address(0xE0);
        vm.expectEmit(true, true, false, false, address(blacklist));
        emit ContentBlacklist.RegionalBodyRegistered(REGION_JP, jpBody);
        vm.prank(admin);
        blacklist.registerRegionalBody(REGION_JP, jpBody);

        assertEq(blacklist.regionalBodyOf(REGION_JP), jpBody);
        assertEq(blacklist.regionOfBody(jpBody), REGION_JP);
    }

    function test_registerRegionalBody_nonFoundation_reverts() public {
        bytes32 role = FOUNDATION_ROLE;
        vm.prank(stranger);
        vm.expectRevert(
            abi.encodeWithSelector(IAccessControl.AccessControlUnauthorizedAccount.selector, stranger, role)
        );
        blacklist.registerRegionalBody(REGION_JP, address(0xE0));
    }

    /// An account with `GOVERNANCE_ROLE` alone cannot register or deregister.
    function test_regionalBodyCalls_governanceDenied() public {
        bytes memory denied =
            abi.encodeWithSelector(IAccessControl.AccessControlUnauthorizedAccount.selector, gov, FOUNDATION_ROLE);
        vm.startPrank(gov);
        vm.expectRevert(denied);
        blacklist.registerRegionalBody(REGION_JP, address(0xE0));
        vm.expectRevert(denied);
        blacklist.deregisterRegionalBody(REGION_US);
        vm.stopPrank();
    }

    function test_foundationRole_isAdministeredByGovernance() public view {
        assertEq(blacklist.getRoleAdmin(FOUNDATION_ROLE), blacklist.GOVERNANCE_ROLE());
    }

    function test_registerRegionalBody_zeroRegion_reverts() public {
        vm.prank(admin);
        vm.expectRevert(ContentBlacklist.MissingRegion.selector);
        blacklist.registerRegionalBody(bytes32(0), address(0xE0));
    }

    function test_registerRegionalBody_zeroBody_reverts() public {
        vm.prank(admin);
        vm.expectRevert(ContentBlacklist.ZeroAddress.selector);
        blacklist.registerRegionalBody(REGION_JP, address(0));
    }

    function test_registerRegionalBody_regionTaken_reverts() public {
        vm.prank(admin);
        vm.expectRevert(
            abi.encodeWithSelector(ContentBlacklist.RegionalBodyAlreadyRegistered.selector, REGION_US, usBody)
        );
        blacklist.registerRegionalBody(REGION_US, address(0xE0));
    }

    function test_registerRegionalBody_bodyServesOtherRegion_reverts() public {
        vm.prank(admin);
        vm.expectRevert(abi.encodeWithSelector(ContentBlacklist.BodyAlreadyServingRegion.selector, usBody, REGION_US));
        blacklist.registerRegionalBody(REGION_JP, usBody);
    }

    function test_deregisterRegionalBody_unbindsAndEmits() public {
        vm.expectEmit(true, true, false, false, address(blacklist));
        emit ContentBlacklist.RegionalBodyDeregistered(REGION_US, usBody);
        vm.prank(admin);
        blacklist.deregisterRegionalBody(REGION_US);

        assertEq(blacklist.regionalBodyOf(REGION_US), address(0));
        assertEq(blacklist.regionOfBody(usBody), bytes32(0));

        vm.prank(usBody);
        vm.expectRevert(abi.encodeWithSelector(ContentBlacklist.NotRegionalBodyFor.selector, REGION_US, usBody));
        blacklist.addTag(REGION_US, TAG_A, NOTICE);
    }

    function test_deregisterRegionalBody_nonFoundation_reverts() public {
        bytes32 role = FOUNDATION_ROLE;
        vm.prank(usBody);
        vm.expectRevert(abi.encodeWithSelector(IAccessControl.AccessControlUnauthorizedAccount.selector, usBody, role));
        blacklist.deregisterRegionalBody(REGION_US);
    }

    function test_deregisterRegionalBody_notRegistered_reverts() public {
        vm.prank(admin);
        vm.expectRevert(abi.encodeWithSelector(ContentBlacklist.RegionalBodyNotRegistered.selector, REGION_JP));
        blacklist.deregisterRegionalBody(REGION_JP);
    }

    /// @notice A deregistered body leaves its tags listed. A new body for the
    ///         region removes them, and the old body can serve another region.
    function test_deregisterRegionalBody_tagsSurviveAndNewBodyRemoves() public {
        _add(usBody, REGION_US, TAG_A);

        address newBody = address(0xE1);
        vm.startPrank(admin);
        blacklist.deregisterRegionalBody(REGION_US);
        blacklist.registerRegionalBody(REGION_US, newBody);
        blacklist.registerRegionalBody(REGION_JP, usBody);
        vm.stopPrank();

        assertTrue(blacklist.isTagged(REGION_US, TAG_A));

        vm.prank(newBody);
        blacklist.removeTag(REGION_US, TAG_A);
        assertFalse(blacklist.isTagged(REGION_US, TAG_A));
    }

    // -----------------------------------------------------------------
    // Paging: tags
    // -----------------------------------------------------------------

    function test_tags_pages() public {
        _add(usBody, REGION_US, TAG_A);
        _add(usBody, REGION_US, TAG_B);
        _add(usBody, REGION_US, TAG_C);

        bytes32[] memory page = blacklist.tags(REGION_US, 0, 2);
        assertEq(page.length, 2);
        assertEq(page[0], TAG_A);
        assertEq(page[1], TAG_B);

        // A short page is the end of the set.
        page = blacklist.tags(REGION_US, 2, 2);
        assertEq(page.length, 1);
        assertEq(page[0], TAG_C);

        // An offset at or past the end returns an empty page.
        assertEq(blacklist.tags(REGION_US, 3, 2).length, 0);
        assertEq(blacklist.tags(REGION_US, 100, 2).length, 0);
        assertEq(blacklist.tags(REGION_EU, 0, 2).length, 0);
    }

    function test_tags_hugeLimitAndOffset_noOverflow() public {
        _add(usBody, REGION_US, TAG_A);
        _add(usBody, REGION_US, TAG_B);

        assertEq(blacklist.tags(REGION_US, 1, type(uint256).max).length, 1);
        assertEq(blacklist.tags(REGION_US, type(uint256).max, type(uint256).max).length, 0);
    }

    // -----------------------------------------------------------------
    // Mutation ledger
    // -----------------------------------------------------------------

    /// @notice Every state change appends one record carrying its kind, the
    ///         write's timestamp, the region and the key (the tag, or the body
    ///         address left-padded to 32 bytes).
    function test_getMutations_recordsKindAtRegionKey() public {
        // setUp registered two bodies.
        assertEq(blacklist.mutationCount(), 2);

        _add(usBody, REGION_US, TAG_A);
        vm.warp(block.timestamp + 1 hours);
        vm.prank(usBody);
        blacklist.removeTag(REGION_US, TAG_A);
        vm.warp(block.timestamp + 1 hours);
        vm.prank(admin);
        blacklist.deregisterRegionalBody(REGION_EU);

        ContentBlacklist.Mutation[] memory log = blacklist.getMutations(0, 10);
        assertEq(log.length, 5);

        _assertMutation(log[0], ContentBlacklist.MutationKind.BODY_REGISTER, 1_000_000, REGION_US, _key(usBody));
        _assertMutation(log[1], ContentBlacklist.MutationKind.BODY_REGISTER, 1_000_000, REGION_EU, _key(euBody));
        _assertMutation(log[2], ContentBlacklist.MutationKind.TAG_ADD, 1_000_000, REGION_US, TAG_A);
        _assertMutation(log[3], ContentBlacklist.MutationKind.TAG_REMOVE, 1_003_600, REGION_US, TAG_A);
        _assertMutation(log[4], ContentBlacklist.MutationKind.BODY_DEREGISTER, 1_007_200, REGION_EU, _key(euBody));
    }

    function test_getMutations_pages() public {
        _add(usBody, REGION_US, TAG_A);
        _add(usBody, REGION_US, TAG_B);
        // Ledger: 2 registrations + 2 adds.

        ContentBlacklist.Mutation[] memory page = blacklist.getMutations(1, 2);
        assertEq(page.length, 2);
        assertEq(page[0].region, REGION_EU);
        assertEq(page[1].key, TAG_A);

        // A short page is the end of the ledger.
        page = blacklist.getMutations(3, 2);
        assertEq(page.length, 1);
        assertEq(page[0].key, TAG_B);

        assertEq(blacklist.getMutations(4, 2).length, 0);
        assertEq(blacklist.getMutations(1, type(uint256).max).length, 3);
        assertEq(blacklist.getMutations(type(uint256).max, type(uint256).max).length, 0);
    }

    // -----------------------------------------------------------------
    // Helpers
    // -----------------------------------------------------------------

    function _add(address body, bytes32 region, bytes32 tag) internal {
        vm.prank(body);
        blacklist.addTag(region, tag, NOTICE);
    }

    function _key(address body) internal pure returns (bytes32) {
        return bytes32(uint256(uint160(body)));
    }

    function _assertMutation(
        ContentBlacklist.Mutation memory m,
        ContentBlacklist.MutationKind kind,
        uint64 at,
        bytes32 region,
        bytes32 key
    ) internal pure {
        assertEq(uint8(m.kind), uint8(kind), "kind");
        assertEq(m.at, at, "at");
        assertEq(m.region, region, "region");
        assertEq(m.key, key, "key");
    }

    function test_renounceRole_governanceRoleReverts() public {
        bytes32 govRole = blacklist.GOVERNANCE_ROLE();
        vm.prank(admin);
        vm.expectRevert(GovernedAccessControl.GovernanceRoleNotRenounceable.selector);
        blacklist.renounceRole(govRole, admin);
        assertTrue(blacklist.hasRole(govRole, admin), "admin keeps governance");
    }

    /// @dev Every other role stays renounceable: the deploy renounces
    ///      `DEFAULT_ADMIN_ROLE` this way.
    function test_renounceRole_adminRoleSucceeds() public {
        bytes32 role = blacklist.DEFAULT_ADMIN_ROLE();
        vm.prank(admin);
        blacklist.renounceRole(role, admin);
        assertFalse(blacklist.hasRole(role, admin), "admin renounced");
    }
}
