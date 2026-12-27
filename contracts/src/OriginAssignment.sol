// SPDX-License-Identifier: MIT
pragma solidity 0.8.28;

import { GovernedAccessControl } from "./GovernedAccessControl.sol";
import { ReentrancyGuard } from "@openzeppelin/contracts/utils/ReentrancyGuard.sol";
import { EnumerableSet } from "@openzeppelin/contracts/utils/structs/EnumerableSet.sol";
import { Math } from "@openzeppelin/contracts/utils/math/Math.sol";

import { IOperatorRegistry } from "./interfaces/IOperatorRegistry.sol";
import { IPublisherRegistryOwnership } from "./interfaces/IPublisherRegistryOwnership.sol";
import { IVettingPolicy } from "./interfaces/IVettingPolicy.sol";

/// @title OriginAssignment
/// @notice The DAO's positive origin authority (ADR 011 § Origin Assignment
///         Authority), split into two planes:
///         - **Vetting (cold).** Whether a publisher wallet may seat origins is
///           decided by a swappable `IVettingPolicy`. The `FOUNDATION_ROLE`
///           holder re-points it with `setVettingPolicy` to move between
///           vetting procedures (manual approval, a timelocked governance
///           grant, an on-chain attestation, or no gate) without changing this
///           contract. `addOrigin` asks the
///           installed policy `isVetted(msg.sender)` and nothing more.
///         - **Origins (hot).** A vetted publisher seats and unseats origins for
///           its OWN namespaces instantly, one operator at a time, choosing
///           freely among registered nodes.
///         - **Suspension (emergency).** The emergency authority suspends one
///           namespace for `SUSPENSION_TERM`, once per namespace. While a
///           namespace is suspended its seats do not count: `getOrigins` is
///           empty and `isAuthorizedOrigin` is false, so every origin
///           attestation under it fails at the node's next seat read. The
///           suspension lapses at the end of its term. The `FOUNDATION_ROLE`
///           holder or the emergency authority lifts it earlier with
///           `liftSuspension`.
///         Namespace 0 (`namespaceId == 0`) has no publisher, so no operator is
///         ever seated for it — `getOrigins(0)` is empty and
///         `isAuthorizedOrigin(0, op)` is always false. Authorized sets are
///         `EnumerableSet`s.
/// @dev    OZ bases per ADR 016 § Contract Inventory: `AccessControl` through
///         `GovernedAccessControl` (governance gating) + `ReentrancyGuard` (all cross-contract reads are views, but
///         the guard matches the inventory and the repo's external-call-then-write
///         convention). Holds no funds. The seat set is a routing hint, and
///         consumers of `getOrigins` filter each operator against
///         `OperatorRegistry.isRegistered` themselves. Origins register with
///         no deposit, so seating checks registration only.
///         `pruneInactiveOrigin` keeps the set from accumulating operators
///         that have left the registry, and moves a migrated operator's seat
///         to its registered successor. `addOrigin` drops each seat whose
///         `migratedTo` chain ends at the address it seats. `removeOrigin`
///         follows the chain of the address it names to the address that
///         holds the seat.
contract OriginAssignment is GovernedAccessControl, ReentrancyGuard {
    using EnumerableSet for EnumerableSet.AddressSet;
    using EnumerableSet for EnumerableSet.UintSet;

    // -----------------------------------------------------------------
    // Roles
    // -----------------------------------------------------------------

    /// @notice The emergency authority (ADR 009 § Emergency Multisig). Holds
    ///         `suspendNamespace` and `liftSuspension` only. Its admin is
    ///         `FOUNDATION_ROLE`, so the foundation assigns and rotates the
    ///         holder.
    bytes32 public constant EMERGENCY_ROLE = keccak256("EMERGENCY_ROLE");

    // -----------------------------------------------------------------
    // Constants
    // -----------------------------------------------------------------

    /// @notice How long an emergency suspension lasts. It is longer than one
    ///         governance vote, so the foundation can unseat or lift before it
    ///         lapses.
    uint64 public constant SUSPENSION_TERM = 14 days;

    /// @notice The most origins one namespace seats. `getOrigins` and
    ///         `assignedOrigins` copy the whole seat set into memory, so
    ///         the bound keeps a node's read inside its `eth_call` gas limit.
    ///         It is a constant with no setter.
    uint256 public constant MAX_ORIGINS_PER_NAMESPACE = 10;

    // -----------------------------------------------------------------
    // Immutables + state
    // -----------------------------------------------------------------

    // forge-lint: disable-next-line(screaming-snake-case-immutable)
    IOperatorRegistry public immutable operatorRegistry;

    // forge-lint: disable-next-line(screaming-snake-case-immutable)
    IPublisherRegistryOwnership public immutable publisherRegistry;

    /// @notice The swappable vetting authority. `addOrigin` seats an origin only
    ///         when `vettingPolicy.isVetted(msg.sender)` is true. The
    ///         foundation re-points it with `setVettingPolicy` to change the vetting
    ///         procedure without changing this contract. Always a concrete
    ///         contract — never `address(0)` (rejected in the constructor and the
    ///         setter), so `addOrigin` needs no zero branch and fails closed.
    IVettingPolicy public vettingPolicy;

    // -----------------------------------------------------------------
    // Storage — authorized sets
    // -----------------------------------------------------------------

    mapping(uint256 namespaceId => EnumerableSet.AddressSet) internal _origins;

    /// @notice Every namespace whose authorized set is currently non-empty.
    /// @dev    Membership within a namespace was always readable via `getOrigins`;
    ///         the KEY SET was not, which is the sole reason a consumer had to
    ///         replay seating events from the deploy block just to learn which
    ///         namespaces exist. Maintained alongside every `_origins` mutation:
    ///         seated on the 0→1 transition in `addOrigin`, withdrawn once the
    ///         last operator is removed or pruned, so `contains(ns)` matches
    ///         `getOrigins(ns).length > 0` exactly.
    EnumerableSet.UintSet internal _assignedNamespaces;

    // -----------------------------------------------------------------
    // Storage — suspensions
    // -----------------------------------------------------------------

    /// @notice The end of a namespace's suspension. The namespace is suspended
    ///         while `block.timestamp < suspendedUntil[namespaceId]`.
    mapping(uint256 namespaceId => uint64 until) public suspendedUntil;

    /// @notice Whether the emergency authority has used its one suspension of
    ///         this namespace. A lift does not reset it, so the emergency
    ///         authority cannot keep a namespace suspended past one term
    ///         without the foundation.
    mapping(uint256 namespaceId => bool used) public emergencySuspensionUsed;

    // -----------------------------------------------------------------
    // Events (ADR 011 § Contract: OriginAssignment)
    // -----------------------------------------------------------------

    event OriginAdded(uint256 indexed namespaceId, address indexed operator, address indexed by);
    /// @notice `operator` lost its seat in `namespaceId` through a
    ///         `removeOrigin`. It is the address that held the seat: the
    ///         address the caller named, or a later address on that address's
    ///         `migratedTo` chain. `by` is the caller.
    event OriginRemoved(uint256 indexed namespaceId, address indexed operator, address indexed by);
    /// @notice `operator`, which has left the registry, left the set: through
    ///         a `pruneInactiveOrigin`, or through an `addOrigin` that seated
    ///         the end of `operator`'s `migratedTo` chain. `pruner` is the
    ///         caller.
    event InactiveOriginPruned(uint256 indexed namespaceId, address indexed operator, address indexed pruner);
    /// @notice A prune moved `from`'s seat to `to`, the registered end of
    ///         `from`'s `migratedTo` chain.
    event OriginMigrated(uint256 indexed namespaceId, address indexed from, address indexed to, address pruner);
    event VettingPolicyUpdated(address indexed oldPolicy, address indexed newPolicy);
    /// @notice `noticeDigest` commits to the notice document that justifies the
    ///         suspension, so each use is publicly attributable.
    event NamespaceSuspended(uint256 indexed namespaceId, uint64 until, bytes32 noticeDigest, address indexed by);
    event NamespaceSuspensionLifted(uint256 indexed namespaceId, address indexed by);

    // -----------------------------------------------------------------
    // Errors
    // -----------------------------------------------------------------

    error ZeroAddress();
    error NotNamespaceOwner(uint256 namespaceId, address caller);
    error TooManyOrigins(uint256 count, uint256 cap);
    error DuplicateOperator(address operator);
    error OperatorNotRegistered(address operator);
    error NotAuthorizedOrigin(uint256 namespaceId, address operator);
    error OperatorStillRegistered(address operator);
    error PublisherNotVetted(address publisher);
    /// @notice The vetting policy address holds no code. `addOrigin` would revert
    ///         on the `isVetted` ABI decode, bricking seating with an opaque
    ///         low-level failure — so the constructor and setter reject it loudly.
    error VettingPolicyNotAContract(address policy);
    error EmergencySuspensionUsed(uint256 namespaceId);
    error ZeroNoticeDigest();
    error NotSuspended(uint256 namespaceId);
    error NotFoundationOrEmergency(address caller);

    // -----------------------------------------------------------------
    // Constructor (ADR 016 § Deployment Order, step 10)
    // -----------------------------------------------------------------

    /// @param operatorRegistry_   Operator registration source.
    /// @param publisherRegistry_  Namespace ownership source.
    /// @param vettingPolicy_      Installed vetting authority. A concrete policy
    ///                            exists from genesis — no `address(0)` phase.
    /// @param admin               `DEFAULT_ADMIN_ROLE` + `GOVERNANCE_ROLE` holder.
    ///                            `FOUNDATION_ROLE` is granted separately.
    constructor(
        IOperatorRegistry operatorRegistry_,
        IPublisherRegistryOwnership publisherRegistry_,
        IVettingPolicy vettingPolicy_,
        address admin
    ) {
        if (
            address(operatorRegistry_) == address(0) || address(publisherRegistry_) == address(0)
                || address(vettingPolicy_) == address(0) || admin == address(0)
        ) {
            revert ZeroAddress();
        }
        // The policy must be a contract: `addOrigin` calls `isVetted` on it, and a
        // non-contract address would revert on the ABI decode instead of failing
        // here. `operatorRegistry_` / `publisherRegistry_` are likewise called, but
        // their own constructors already ran, so only the policy needs the guard.
        if (address(vettingPolicy_).code.length == 0) revert VettingPolicyNotAContract(address(vettingPolicy_));
        operatorRegistry = operatorRegistry_;
        publisherRegistry = publisherRegistry_;
        vettingPolicy = vettingPolicy_;

        _grantRole(DEFAULT_ADMIN_ROLE, admin);
        _grantRole(GOVERNANCE_ROLE, admin);
        _setRoleAdmin(EMERGENCY_ROLE, FOUNDATION_ROLE);
    }

    // -----------------------------------------------------------------
    // Origin seating (hot path: vetted publisher, instant, one operator)
    // -----------------------------------------------------------------

    /// @notice A vetted publisher seats one more operator as an origin for its
    ///         own namespace. Effective immediately. Seating an address also
    ///         drops each seated address whose `migratedTo` chain ends at it
    ///         (`InactiveOriginPruned`), so one operator never holds two seats
    ///         in one namespace and a later removal of the address lasts. A
    ///         dropped seat frees its slot before the cap check.
    /// @dev This function is the only path that could seat an address beside
    ///      the end of its own chain: a migration target is an address that
    ///      never registered, and only a registered address takes a seat, so a
    ///      seated address never becomes a migration target. Without the drop,
    ///      a prune of the old address would seat the chain end again after
    ///      its removal.
    ///      The drop walks the whole `migratedTo` chain of every seat, so the
    ///      gas of this call grows with the chain lengths, about one external
    ///      read per hop. Only the seated operator lengthens its own chain, one
    ///      `migrate` per hop. A chain long enough to push this call past the
    ///      block gas limit blocks seating in the namespace until the
    ///      publisher or the foundation calls `removeOrigin` with the seated
    ///      address. That call removes the seat at once and reads no chain.
    ///      Validation covers ONLY `operator`. Operators already in the set are
    ///      never re-checked, so a transient failure on a live origin cannot
    ///      block seating a new one (issue #1107). The external reads
    ///      (`isVetted`, `ownerOf`, `isRegistered`, `migratedTo`) mix with the
    ///      set writes; this is safe under `nonReentrant`, because every
    ///      external call is a view.
    // slither-disable-next-line reentrancy-no-eth
    function addOrigin(uint256 namespaceId, address operator) external nonReentrant {
        // Vetting first: it is the blocking prerequisite an unvetted caller must
        // act on, so checking it before the `ownerOf` read reports the actionable
        // error. The policy read is a view STATICCALL; a reverting (misconfigured)
        // policy fails the call closed, which is the intended posture.
        // aderyn-ignore-next-line(reentrancy-state-change)
        if (!vettingPolicy.isVetted(msg.sender)) revert PublisherNotVetted(msg.sender);
        // aderyn-ignore-next-line(reentrancy-state-change)
        if (publisherRegistry.ownerOf(namespaceId) != msg.sender) revert NotNamespaceOwner(namespaceId, msg.sender);
        // aderyn-ignore-next-line(reentrancy-state-change)
        if (!operatorRegistry.isRegistered(operator)) revert OperatorNotRegistered(operator);

        // Duplicate BEFORE cap: re-adding an operator that is already seated is a
        // caller error whatever the set size, and reporting `TooManyOrigins` for
        // it would name a count the set never reaches.
        // Both guards read the set instead of reacting to `add`'s return
        // value, which would make a doomed at-cap call pay for two SSTOREs it
        // then throws away, because a revert refunds only the gas left, not
        // the gas already spent. The cap guard follows the drop, so a call
        // that frees a slot passes, and a call that drops nothing and meets
        // the cap reverts before any write.
        EnumerableSet.AddressSet storage set = _origins[namespaceId];
        if (set.contains(operator)) revert DuplicateOperator(operator);
        _dropPredecessors(namespaceId, set, operator);
        uint256 seated = set.length();
        if (seated >= MAX_ORIGINS_PER_NAMESPACE) revert TooManyOrigins(seated + 1, MAX_ORIGINS_PER_NAMESPACE);
        // Necessarily true: the `contains` guard above already rejected a repeat.
        // slither-disable-next-line unused-return
        set.add(operator);
        // Idempotent: the namespace enters the key set on its 0→1 transition and
        // the later adds are no-ops.
        // slither-disable-next-line unused-return
        _assignedNamespaces.add(namespaceId);

        emit OriginAdded(namespaceId, operator, msg.sender);
    }

    /// @notice Publisher (own namespace) or the `FOUNDATION_ROLE` holder (any)
    ///         unseats one operator.
    ///
    ///         The call unseats `operator`, or else the first address on its
    ///         `migratedTo` chain that holds a seat. A `pruneInactiveOrigin`
    ///         can move a migrated seat to the end of the chain. The removal
    ///         still reaches that seat when a migration and a prune come
    ///         before the call. `OriginRemoved` names the address that lost
    ///         the seat. The call reverts `NotAuthorizedOrigin` when no address
    ///         on the chain holds a seat. The walk has no hop bound. Its gas
    ///         grows with the number of hops before the seat, and only the
    ///         operator adds hops. A call that names the seated address reads
    ///         no chain.
    // slither-disable-next-line reentrancy-no-eth
    function removeOrigin(uint256 namespaceId, address operator) external nonReentrant {
        if (!hasRole(FOUNDATION_ROLE, msg.sender)) {
            // aderyn-ignore-next-line(reentrancy-state-change)
            if (publisherRegistry.ownerOf(namespaceId) != msg.sender) {
                revert NotNamespaceOwner(namespaceId, msg.sender);
            }
        }
        EnumerableSet.AddressSet storage set = _origins[namespaceId];
        address seat = operator;
        while (!set.remove(seat)) {
            // A seated address ends the walk. A zero `migratedTo` means that
            // no address on the chain holds a seat.
            // slither-disable-next-line calls-loop
            seat = operatorRegistry.migratedTo(seat);
            if (seat == address(0)) revert NotAuthorizedOrigin(namespaceId, operator);
        }
        _pruneEmptyNamespace(namespaceId);
        emit OriginRemoved(namespaceId, seat, msg.sender);
    }

    /// @notice Permissionless: remove an operator that has left the registry
    ///         from a namespace's set. The contract checks
    ///         `OperatorRegistry.isRegistered` itself, so a caller cannot grief
    ///         by naming a registered operator. Consumers already skip an
    ///         unregistered operator at routing time, so a removal only keeps
    ///         the on-chain set from accumulating dead entries against the
    ///         per-namespace cap.
    ///
    ///         The seat of an operator that migrated follows it. The seat moves
    ///         to the end of the `migratedTo` chain when that address is
    ///         registered and not seated (`OriginMigrated`). Otherwise the call
    ///         removes it (`InactiveOriginPruned`). `addOrigin` keeps an
    ///         address and its chain end out of one set, so the "seated" case
    ///         is a defensive branch, and a removal of the chain end lasts.
    ///         Consumers route to the new address only after the move. Only a
    ///         `migrate` that the operator sends and the new address signs
    ///         sets the target, so a caller cannot choose it. A `removeOrigin`
    ///         of the old address or of the new address unseats the new
    ///         address. The move swaps one seat for
    ///         another, so it succeeds when the set is at the cap and keeps the
    ///         namespace assigned.
    // slither-disable-next-line reentrancy-no-eth
    function pruneInactiveOrigin(uint256 namespaceId, address operator) external nonReentrant {
        // aderyn-ignore-next-line(reentrancy-state-change)
        if (operatorRegistry.isRegistered(operator)) revert OperatorStillRegistered(operator);
        // aderyn-ignore-next-line(reentrancy-state-change)
        address successor = _registeredSuccessor(operator);
        EnumerableSet.AddressSet storage set = _origins[namespaceId];
        if (!set.remove(operator)) revert NotAuthorizedOrigin(namespaceId, operator);
        if (successor != address(0) && set.add(successor)) {
            emit OriginMigrated(namespaceId, operator, successor, msg.sender);
            return;
        }
        _pruneEmptyNamespace(namespaceId);
        emit InactiveOriginPruned(namespaceId, operator, msg.sender);
    }

    // -----------------------------------------------------------------
    // Suspension (emergency authority, bounded; the foundation lifts)
    // -----------------------------------------------------------------

    /// @notice The emergency authority suspends `namespaceId` for
    ///         `SUSPENSION_TERM`. Its seats stop counting at once and count
    ///         again when the term ends. The emergency authority suspends each
    ///         namespace at most once; a later suspension needs the
    ///         foundation, which unseats the namespace's origins with
    ///         `removeOrigin`.
    /// @param noticeDigest Commits to the notice document behind the
    ///         suspension. Zero is rejected.
    function suspendNamespace(uint256 namespaceId, bytes32 noticeDigest) external onlyRole(EMERGENCY_ROLE) {
        if (noticeDigest == bytes32(0)) revert ZeroNoticeDigest();
        if (emergencySuspensionUsed[namespaceId]) revert EmergencySuspensionUsed(namespaceId);
        emergencySuspensionUsed[namespaceId] = true;
        uint64 until = uint64(block.timestamp) + SUSPENSION_TERM;
        suspendedUntil[namespaceId] = until;
        emit NamespaceSuspended(namespaceId, until, noticeDigest, msg.sender);
    }

    /// @notice The `FOUNDATION_ROLE` holder or the emergency authority ends a
    ///         live suspension before its term. The namespace's seats count
    ///         again at once. A lift leaves `emergencySuspensionUsed` set, so
    ///         the emergency authority cannot suspend the namespace again.
    function liftSuspension(uint256 namespaceId) external {
        if (!hasRole(FOUNDATION_ROLE, msg.sender) && !hasRole(EMERGENCY_ROLE, msg.sender)) {
            revert NotFoundationOrEmergency(msg.sender);
        }
        if (!isSuspended(namespaceId)) revert NotSuspended(namespaceId);
        suspendedUntil[namespaceId] = 0;
        emit NamespaceSuspensionLifted(namespaceId, msg.sender);
    }

    // -----------------------------------------------------------------
    // Foundation setter
    // -----------------------------------------------------------------

    /// @notice Install a different vetting policy, changing the vetting procedure
    ///         without touching this contract. Rejecting `address(0)` keeps
    ///         `addOrigin` branch-free and fail-closed — "deny everyone" is a
    ///         policy whose `isVetted` returns false, not a null policy. The
    ///         policy must be a contract: an EOA (or not-yet-deployed address)
    ///         would make `addOrigin`'s `isVetted` call revert on ABI decode, so
    ///         a misconfiguration fails loudly here instead of bricking seating.
    function setVettingPolicy(IVettingPolicy newPolicy) external onlyRole(FOUNDATION_ROLE) {
        if (address(newPolicy) == address(0)) revert ZeroAddress();
        if (address(newPolicy).code.length == 0) revert VettingPolicyNotAContract(address(newPolicy));
        address old = address(vettingPolicy);
        vettingPolicy = newPolicy;
        emit VettingPolicyUpdated(old, address(newPolicy));
    }

    // -----------------------------------------------------------------
    // Views
    // -----------------------------------------------------------------

    /// @notice Strict set membership, false while the namespace is suspended.
    ///         `namespaceId == 0` has no set, so this is always false.
    function isAuthorizedOrigin(uint256 namespaceId, address operator) external view returns (bool) {
        return !isSuspended(namespaceId) && _origins[namespaceId].contains(operator);
    }

    /// @notice The namespace's seated origins, empty while it is suspended. A
    ///         suspension keeps the seats in storage, so they count again when
    ///         it ends.
    function getOrigins(uint256 namespaceId) public view returns (address[] memory) {
        if (isSuspended(namespaceId)) return new address[](0);
        return _origins[namespaceId].values();
    }

    /// @notice Whether `namespaceId`'s seats are currently suspended.
    function isSuspended(uint256 namespaceId) public view returns (bool) {
        // A term is days long, so a validator's seconds of timestamp drift
        // cannot matter.
        // forge-lint: disable-next-line(block-timestamp)
        return block.timestamp < suspendedUntil[namespaceId];
    }

    /// @notice How many namespaces currently have a non-empty authorized set.
    function assignedNamespaceCount() external view returns (uint256) {
        return _assignedNamespaces.length();
    }

    /// @notice A page of the namespaces that currently have seats, each with
    ///         its origins: `origins[i]` equals `getOrigins(namespaceIds[i])`,
    ///         so it is empty while that namespace is suspended. A consumer
    ///         reads every seat by paging this.
    /// @dev    Order is NOT stable across mutations (swap-and-pop on removal), so
    ///         page every offset at ONE pinned block height and re-check
    ///         `assignedNamespaceCount` there. `limit` is clamped against the
    ///         remaining length rather than compared as `offset + limit`, which
    ///         can overflow.
    function assignedOrigins(uint256 offset, uint256 limit)
        external
        view
        returns (uint256[] memory namespaceIds, address[][] memory origins)
    {
        uint256 len = _assignedNamespaces.length();
        uint256 n = offset >= len ? 0 : Math.min(limit, len - offset);
        namespaceIds = new uint256[](n);
        origins = new address[][](n);
        for (uint256 i = 0; i < n; ++i) {
            uint256 namespaceId = _assignedNamespaces.at(offset + i);
            namespaceIds[i] = namespaceId;
            origins[i] = getOrigins(namespaceId);
        }
    }

    /// @notice Whether `publisher` may currently seat origins, per the installed
    ///         policy. A passthrough so callers reading vetting status need not
    ///         know the policy address.
    function isVettedPublisher(address publisher) external view returns (bool) {
        return vettingPolicy.isVetted(publisher);
    }

    // -----------------------------------------------------------------
    // Internal
    // -----------------------------------------------------------------

    /// @dev `_chainEnd(operator)` when that address is registered, else zero.
    function _registeredSuccessor(address operator) internal view returns (address) {
        address end = _chainEnd(operator);
        if (end == address(0) || !operatorRegistry.isRegistered(end)) return address(0);
        return end;
    }

    /// @dev The address at the end of `operator`'s `migratedTo` chain, or zero
    ///      when `operator` never migrated. It does not check registration.
    ///      Each hop is a `migrate` the operator sent, and a migrated address
    ///      cannot migrate again or be a migration target, so the chain ends.
    ///      The walk has no hop bound: its gas grows with the chain length,
    ///      which only the operator sets.
    function _chainEnd(address operator) internal view returns (address end) {
        // `_dropPredecessors` calls this once per seat, at most
        // `MAX_ORIGINS_PER_NAMESPACE` times.
        // slither-disable-next-line calls-loop
        for (address next = operatorRegistry.migratedTo(operator); next != address(0);) {
            end = next;
            // Only the operator lengthens the chain, one `migrate` per hop,
            // and the caller pays one read per hop.
            // slither-disable-next-line calls-loop
            next = operatorRegistry.migratedTo(next);
        }
    }

    /// @dev Remove each address seated in `namespaceId` whose `migratedTo`
    ///      chain ends at `operator`, and emit `InactiveOriginPruned` for it.
    ///      The set holds at most `MAX_ORIGINS_PER_NAMESPACE` addresses. The
    ///      loop walks a memory copy, because a removal reorders the set. It
    ///      does not call `_pruneEmptyNamespace`: the set can empty here, but
    ///      `addOrigin` adds `operator` right after, so the namespace stays
    ///      assigned.
    function _dropPredecessors(uint256 namespaceId, EnumerableSet.AddressSet storage set, address operator) internal {
        address[] memory seats = set.values();
        for (uint256 i = 0; i < seats.length; ++i) {
            address seat = seats[i];
            // slither-disable-next-line calls-loop
            if (_chainEnd(seat) != operator) continue;
            // Necessarily true: `seat` comes from the set and appears once.
            // slither-disable-next-line unused-return
            set.remove(seat);
            emit InactiveOriginPruned(namespaceId, seat, msg.sender);
        }
    }

    /// @dev Withdraw `namespaceId` from the key set once its last authorized
    ///      operator is gone, keeping `_assignedNamespaces` equal to
    ///      "namespaces with a non-empty set" rather than "namespaces ever
    ///      assigned". Called after every single-operator removal.
    function _pruneEmptyNamespace(uint256 namespaceId) internal {
        if (_origins[namespaceId].length() == 0) {
            // slither-disable-next-line unused-return
            _assignedNamespaces.remove(namespaceId);
        }
    }
}
