// SPDX-License-Identifier: MIT
pragma solidity 0.8.28;

import { AccessControl } from "@openzeppelin/contracts/access/AccessControl.sol";
import { EnumerableSet } from "@openzeppelin/contracts/utils/structs/EnumerableSet.sol";

/// @title ContentBlacklist
/// @notice Regional notice lists (ADR 011 § Regional notice lists). Each list
///         holds one-way tags, `tag = blake3::derive_key("decdn deny-tag v1", H)`,
///         never the content hash `H`. A node computes the tag of each hash it
///         looks up and tests it against the lists of the regions it follows. A
///         reader who does not already know `H` learns nothing from a tag.
/// @dev    Only the body registered for a region writes that region's list.
///         Governance registers and deregisters bodies. The contract holds no
///         funds, makes no external calls and has no pause.
contract ContentBlacklist is AccessControl {
    using EnumerableSet for EnumerableSet.Bytes32Set;

    // -----------------------------------------------------------------
    // Roles
    // -----------------------------------------------------------------

    bytes32 public constant GOVERNANCE_ROLE = keccak256("GOVERNANCE_ROLE");

    // -----------------------------------------------------------------
    // Types
    // -----------------------------------------------------------------

    /// @notice What a `Mutation` record does (ADR 011 § Following the mutation
    ///         ledger). Order is ABI-frozen: the value is persisted in the
    ///         ledger.
    enum MutationKind {
        // `addTag`. `key` is the tag.
        TAG_ADD,
        // `removeTag`. `key` is the tag.
        TAG_REMOVE,
        // `registerRegionalBody`. `key` is the body address. Changes no tag.
        BODY_REGISTER,
        // `deregisterRegionalBody`. `key` is the body address. Changes no tag:
        // the region's list stays as it is until a new body edits it.
        BODY_DEREGISTER
    }

    /// @notice One append-only ledger record. `kind` and `at` pack into one
    ///         slot. `at` is the write's `block.timestamp`. `region` is the
    ///         region key, and `key` is the tag or the body address left-padded
    ///         to 32 bytes.
    struct Mutation {
        MutationKind kind;
        uint64 at;
        bytes32 region;
        bytes32 key;
    }

    // -----------------------------------------------------------------
    // Storage
    // -----------------------------------------------------------------

    /// @notice The body that writes `region`'s list, or `address(0)`.
    mapping(bytes32 region => address body) public regionalBodyOf;

    /// @notice The region `body` writes, or `bytes32(0)`. One region per body.
    mapping(address body => bytes32 region) public regionOfBody;

    /// @dev The tag set of each region.
    mapping(bytes32 region => EnumerableSet.Bytes32Set) internal _regionTags;

    /// @dev The mutation ledger a node follows by `eth_call`. A call that leaves
    ///      the state as it was appends nothing.
    Mutation[] internal _mutations;

    // -----------------------------------------------------------------
    // Events
    // -----------------------------------------------------------------

    /// @notice `region`'s body listed `tag`. `noticeDigest` is the body's
    ///         digest of the notice it acts on. It binds the entry to the
    ///         notice for audit and says nothing about the content.
    event TagAdded(bytes32 indexed region, bytes32 indexed tag, bytes32 noticeDigest);
    /// @notice `region`'s body removed `tag`.
    event TagRemoved(bytes32 indexed region, bytes32 indexed tag);
    event RegionalBodyRegistered(bytes32 indexed region, address indexed body);
    event RegionalBodyDeregistered(bytes32 indexed region, address indexed body);

    // -----------------------------------------------------------------
    // Errors
    // -----------------------------------------------------------------

    error ZeroAddress();
    error ZeroTag();
    error MissingRegion();
    /// @notice The caller is not the body registered for `region`.
    error NotRegionalBodyFor(bytes32 region, address caller);
    error TagNotListed(bytes32 region, bytes32 tag);
    error RegionalBodyAlreadyRegistered(bytes32 region, address body);
    /// @notice The candidate body already writes another region.
    error BodyAlreadyServingRegion(address body, bytes32 region);
    error RegionalBodyNotRegistered(bytes32 region);

    // -----------------------------------------------------------------
    // Constructor
    // -----------------------------------------------------------------

    constructor(address admin) {
        if (admin == address(0)) revert ZeroAddress();
        _grantRole(DEFAULT_ADMIN_ROLE, admin);
        _grantRole(GOVERNANCE_ROLE, admin);
    }

    // -----------------------------------------------------------------
    // Regional lists
    // -----------------------------------------------------------------

    /// @notice List `tag` in `region`. Only `region`'s registered body.
    /// @dev    A tag already listed keeps its place. The event still records
    ///         the new notice, and the ledger appends nothing.
    function addTag(bytes32 region, bytes32 tag, bytes32 noticeDigest) external {
        _requireBodyFor(region);
        if (tag == bytes32(0)) revert ZeroTag();
        if (_regionTags[region].add(tag)) _log(MutationKind.TAG_ADD, region, tag);
        emit TagAdded(region, tag, noticeDigest);
    }

    /// @notice Remove `tag` from `region`. Only `region`'s registered body.
    function removeTag(bytes32 region, bytes32 tag) external {
        _requireBodyFor(region);
        if (!_regionTags[region].remove(tag)) revert TagNotListed(region, tag);
        _log(MutationKind.TAG_REMOVE, region, tag);
        emit TagRemoved(region, tag);
    }

    /// @notice True while `tag` is listed in `region`.
    function isTagged(bytes32 region, bytes32 tag) external view returns (bool) {
        return _regionTags[region].contains(tag);
    }

    /// @notice How many tags `region` lists. Companion to `tags`.
    function tagCount(bytes32 region) external view returns (uint256) {
        return _regionTags[region].length();
    }

    /// @notice A page of `region`'s tags, starting at `offset` and at most
    ///         `limit` long. A page shorter than `limit` means the end of the set.
    /// @dev    Order is not stable across mutations: removal is swap-and-pop. A
    ///         node pages every offset at one pinned block, together with
    ///         `mutationCount` at that block, and then follows the ledger from
    ///         that count (ADR 011 § Node behavior).
    function tags(bytes32 region, uint256 offset, uint256 limit) external view returns (bytes32[] memory page) {
        EnumerableSet.Bytes32Set storage set = _regionTags[region];
        uint256 len = set.length();
        if (offset >= len) return new bytes32[](0);
        // `len - offset` rather than `offset + limit`, which can overflow.
        uint256 n = len - offset;
        if (n > limit) n = limit;
        page = new bytes32[](n);
        for (uint256 i = 0; i < n; ++i) {
            page[i] = set.at(offset + i);
        }
    }

    // -----------------------------------------------------------------
    // Mutation ledger
    // -----------------------------------------------------------------

    /// @notice How many records the mutation ledger holds. A node polls this
    ///         by `eth_call` and reads `getMutations` only when it moves.
    function mutationCount() external view returns (uint256) {
        return _mutations.length;
    }

    /// @notice A page of the mutation ledger, starting at `from` and at most
    ///         `limit` long, in append order. A page shorter than `limit` means
    ///         the end of the ledger.
    /// @dev    The ledger is append-only, so a record's index never changes and
    ///         a cursor stays valid across any number of later writes.
    function getMutations(uint256 from, uint256 limit) external view returns (Mutation[] memory page) {
        uint256 len = _mutations.length;
        if (from >= len) return new Mutation[](0);
        // `len - from` rather than `from + limit`, which can overflow.
        uint256 n = len - from;
        if (n > limit) n = limit;
        page = new Mutation[](n);
        for (uint256 i = 0; i < n; ++i) {
            page[i] = _mutations[from + i];
        }
    }

    // -----------------------------------------------------------------
    // Regional bodies (ADR 011 § Regional bodies)
    // -----------------------------------------------------------------

    /// @notice Bind `body` to `region`. Governance only. One body per region
    ///         and one region per body.
    function registerRegionalBody(bytes32 region, address body) external onlyRole(GOVERNANCE_ROLE) {
        if (region == bytes32(0)) revert MissingRegion();
        if (body == address(0)) revert ZeroAddress();
        address current = regionalBodyOf[region];
        if (current != address(0)) revert RegionalBodyAlreadyRegistered(region, current);
        bytes32 existing = regionOfBody[body];
        if (existing != bytes32(0)) revert BodyAlreadyServingRegion(body, existing);

        regionalBodyOf[region] = body;
        regionOfBody[body] = region;
        _log(MutationKind.BODY_REGISTER, region, bytes32(uint256(uint160(body))));
        emit RegionalBodyRegistered(region, body);
    }

    /// @notice Unbind `region`'s body. Governance only. The region's tags stay
    ///         listed.
    function deregisterRegionalBody(bytes32 region) external onlyRole(GOVERNANCE_ROLE) {
        address body = regionalBodyOf[region];
        if (body == address(0)) revert RegionalBodyNotRegistered(region);
        delete regionalBodyOf[region];
        delete regionOfBody[body];
        _log(MutationKind.BODY_DEREGISTER, region, bytes32(uint256(uint160(body))));
        emit RegionalBodyDeregistered(region, body);
    }

    // -----------------------------------------------------------------
    // Internal helpers
    // -----------------------------------------------------------------

    function _requireBodyFor(bytes32 region) internal view {
        if (region == bytes32(0) || regionalBodyOf[region] != msg.sender) {
            revert NotRegionalBodyFor(region, msg.sender);
        }
    }

    function _log(MutationKind kind, bytes32 region, bytes32 key) internal {
        _mutations.push(Mutation({ kind: kind, at: uint64(block.timestamp), region: region, key: key }));
    }
}
