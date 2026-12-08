// SPDX-License-Identifier: MIT
pragma solidity 0.8.28;

import { Test } from "forge-std/Test.sol";

import { OperatorRegistry } from "../src/OperatorRegistry.sol";
import { Token } from "../src/Token.sol";

import { MockEd25519Verifier } from "./mocks/MockEd25519Verifier.sol";

/// @notice Drives one `OperatorRegistry` through random sequences of
///         self-funds, third-party funds, withdrawals, declarations,
///         rejoins, re-registrations, NodeId rotations, deregistrations,
///         migrations, pokes, `k` and floor steps, and time. Each operator is
///         a lineage: the addresses it moves through by `migrate`, newest
///         last.
/// @dev    After every action the handler reads the uncapped weight
///         (`weight`) each address holds for the current and the last fully
///         elapsed epoch, and keeps the largest it saw per address and epoch.
///         It also records the network sum and each address's capacity for
///         those epochs the first time it reads them. A call the handler
///         expects to succeed is made bare, so a revert fails the campaign; a
///         call it expects to fail names the error.
contract RegistryCapacityHandler is Test {
    uint64 internal constant EPOCH = 7 days;
    bytes32 internal constant TERMS_HASH = keccak256("decdn operator terms v1");

    OperatorRegistry internal registry;
    Token internal token;
    address internal admin;

    /// Every address of each lineage, in migration order.
    address[][] internal _lineages;
    uint256 internal _nextPk = 0xC0DE00;
    uint256 internal _nodeNonce;

    /// The epochs the handler read weights for, in order.
    uint64[] internal _epochs;
    mapping(uint64 epoch => bool) internal _seen;
    /// The largest weight an address was seen to hold for an epoch.
    mapping(address operator => mapping(uint64 epoch => uint256)) public ghostWeight;
    /// The network sum for an epoch, as first read.
    mapping(uint64 epoch => uint256) public ghostTotal;
    /// An address's capacity for an epoch, as first read.
    mapping(address operator => mapping(uint64 epoch => uint256)) public ghostDeclared;
    mapping(address operator => mapping(uint64 epoch => bool)) internal _declaredSeen;

    /// Successful calls per action, to show the campaign reaches each path.
    uint256 public migrations;
    uint256 public rejoins;
    uint256 public reregistrations;

    modifier observed() {
        _;
        _observe();
    }

    constructor(OperatorRegistry registry_, Token token_, address admin_, uint256[] memory pks) {
        registry = registry_;
        token = token_;
        admin = admin_;
        for (uint256 i = 0; i < pks.length; i++) {
            _lineages.push();
            _lineages[i].push(vm.addr(pks[i]));
        }
        _observe();
    }

    function lineageCount() external view returns (uint256) {
        return _lineages.length;
    }

    function lineage(uint256 i) external view returns (address[] memory) {
        return _lineages[i];
    }

    function epochs() external view returns (uint64[] memory) {
        return _epochs;
    }

    /// @notice The weight `DecdnGovernor` gives `op` for `epoch` before its
    ///         share cap, tenure ramp and bit/s scaling: the capacity it pays
    ///         for (`declaredMbpsAtEpoch`, in Mbps) while it participates,
    ///         else 0.
    function weight(address op, uint64 epoch) public view returns (uint256) {
        return registry.isParticipating(op, epoch) ? registry.declaredMbpsAtEpoch(op, epoch) : 0;
    }

    function _epoch() internal view returns (uint64) {
        return uint64(block.timestamp / EPOCH);
    }

    function _head(uint256 seed) internal view returns (uint256 i, address op) {
        i = seed % _lineages.length;
        address[] storage l = _lineages[i];
        op = l[l.length - 1];
    }

    // -----------------------------------------------------------------
    // Actions
    // -----------------------------------------------------------------

    /// @notice A fund the operator sends to its own deposit, which may start
    ///         a run.
    function fundSelf(uint256 seed, uint256 amount) external observed {
        (, address op) = _head(seed);
        amount = bound(amount, 1, 3000e18);
        token.transfer(op, amount);
        vm.startPrank(op);
        token.approve(address(registry), amount);
        registry.fund(op, amount);
        vm.stopPrank();
    }

    /// @notice A fund from a third party, which never starts a run. It may
    ///         target a retired address, which reverts.
    function fundOther(uint256 seed, uint256 amount) external observed {
        address[] storage l = _lineages[seed % _lineages.length];
        address op = l[uint256(keccak256(abi.encode(seed))) % l.length];
        amount = bound(amount, 1, 3000e18);
        token.approve(address(registry), amount);
        if (registry.migratedTo(op) != address(0)) vm.expectPartialRevert(OperatorRegistry.AddressMigrated.selector);
        registry.fund(op, amount);
    }

    /// @notice A withdrawal from the settled deposit, which may leave it
    ///         short of the next epoch, so the run lapses.
    function withdraw(uint256 seed, uint256 amount) external observed {
        (, address op) = _head(seed);
        uint256 dep = registry.projectedDeposit(op);
        if (dep == 0) return;
        amount = bound(amount, 1, dep);
        vm.prank(op);
        registry.withdraw(amount, address(this));
    }

    function declare(uint256 seed, uint256 mbps) external observed {
        (, address op) = _head(seed);
        mbps = bound(mbps, 0, 1000);
        vm.prank(op);
        registry.declareMbps(mbps);
    }

    /// @notice Start a new run. It succeeds for a registered operator with
    ///         no live run whose settled deposit covers one epoch.
    function rejoin(uint256 seed) external observed {
        (, address op) = _head(seed);
        if (!registry.isRegistered(op)) {
            vm.expectRevert(OperatorRegistry.NodeNotActive.selector);
        } else if (registry.participatingSince(op) != 0) {
            vm.expectRevert(OperatorRegistry.AlreadyParticipating.selector);
        } else if (registry.projectedDeposit(op) < _joinCost(op)) {
            vm.expectPartialRevert(OperatorRegistry.InsufficientDeposit.selector);
        } else {
            rejoins++;
        }
        vm.prank(op);
        registry.rejoin();
    }

    function deregister(uint256 seed) external observed {
        (, address op) = _head(seed);
        if (!registry.isRegistered(op)) vm.expectRevert(OperatorRegistry.NodeNotActive.selector);
        vm.prank(op);
        registry.deregisterNode();
    }

    /// @notice Register a deregistered lineage head again under the NodeId it
    ///         still holds, which may start a run. One time in three it first
    ///         rotates to a fresh NodeId with `bindNodeId`.
    function reregister(uint256 seed) external observed {
        (, address op) = _head(seed);
        if (registry.isRegistered(op)) return;
        bytes32 nodeId = registry.addressToNodeId(op);
        if (nodeId == bytes32(0) || uint256(keccak256(abi.encode(seed))) % 3 == 0) {
            nodeId = keccak256(abi.encode(op, ++_nodeNonce));
            vm.prank(op);
            registry.bindNodeId(nodeId, hex"01");
        }
        vm.prank(op);
        registry.registerNode(nodeId, hex"", "", TERMS_HASH, hex"01");
        reregistrations++;
    }

    /// @notice Move a lineage's registration to a fresh address that signs
    ///         the acceptance. One time in two a third party funds the target
    ///         of a live move first, so the move merges a deposit the target
    ///         already holds.
    function migrate(uint256 seed, uint256 preFund) external observed {
        (uint256 i, address from) = _head(seed);
        uint256 pk = _nextPk++;
        address to = vm.addr(pk);
        bool active = registry.isRegistered(from);
        if (active && uint256(keccak256(abi.encode(preFund))) % 2 == 0) {
            preFund = bound(preFund, 1, 3000e18);
            token.approve(address(registry), preFund);
            registry.fund(to, preFund);
        }
        (uint8 v, bytes32 r, bytes32 s) = vm.sign(pk, registry.migrationDigest(from, to));
        if (!active) vm.expectRevert(OperatorRegistry.NodeNotActive.selector);
        vm.prank(from);
        registry.migrate(to, abi.encodePacked(r, s, v));
        if (active) {
            _lineages[i].push(to);
            migrations++;
        }
    }

    /// @notice Settle a subset of every address the handler knows, picked by
    ///         the bits of a hash of `mask`, in one batch. Unpicked slots stay
    ///         zero, which `poke` skips.
    function poke(uint256 mask) external observed {
        uint256 n;
        for (uint256 i = 0; i < _lineages.length; i++) {
            n += _lineages[i].length;
        }
        address[] memory all = new address[](n);
        uint256 k;
        uint256 h = uint256(keccak256(abi.encode(mask)));
        for (uint256 i = 0; i < _lineages.length; i++) {
            for (uint256 j = 0; j < _lineages[i].length; j++) {
                if ((h / 2 ** (k % 256)) % 2 == 1) all[k] = _lineages[i][j];
                k++;
            }
        }
        registry.poke(all);
    }

    /// @notice A `k` step. Steps in one epoch share its 50%-120% band, so a
    ///         step past it reverts.
    function scaleK(uint256 bps) external observed {
        bps = bound(bps, 5000, 12_000);
        vm.prank(admin);
        try registry.scaleK(bps, _epoch()) { }
        catch (bytes memory err) {
            assertEq(bytes4(err), OperatorRegistry.KStepOutOfBounds.selector);
        }
    }

    function setMinDeclaredMbps(uint256 newMin) external observed {
        newMin = bound(newMin, 100, 1000);
        vm.prank(admin);
        registry.setMinDeclaredMbps(newMin);
    }

    /// @notice Advance time: three in four steps are short (1 hour to 1 day),
    ///         so several actions usually share an epoch; the rest jump one to
    ///         two epochs.
    function warp(uint256 secs) external observed {
        uint256 step = uint256(keccak256(abi.encode(secs))) % 4 == 0
            ? bound(secs, 7 days, 2 * 7 days)
            : bound(secs, 1 hours, 1 days);
        vm.warp(block.timestamp + step);
    }

    /// @notice Cross into the next epoch, up to a day past its start.
    function nextEpoch(uint256 secs) external observed {
        vm.warp((uint256(_epoch()) + 1) * EPOCH + bound(secs, 0, 1 days));
    }

    /// @dev The deposit a join needs now: one epoch of `max(declared, floor)`
    ///      at the live `k` and supply, which a join prices at even after a
    ///      `k` step in the same epoch.
    function _joinCost(address op) internal view returns (uint256) {
        uint256 mbps = registry.declaredMbps(op);
        uint256 floor = registry.minDeclaredMbps();
        return (mbps > floor ? mbps : floor) * (registry.k() * token.totalSupply() / 1e18);
    }

    // -----------------------------------------------------------------
    // Ghost bookkeeping
    // -----------------------------------------------------------------

    /// @dev Read each address's weight for the current and the last fully
    ///      elapsed epoch, and record each sum and capacity read for the
    ///      first time. Every write lands at the next epoch, except the 0
    ///      `migrate` writes for its fresh target at the current one, which
    ///      lands before the handler first reads the target; so both values
    ///      are final when read.
    function _observe() internal {
        uint64 cur = _epoch();
        for (uint64 e = cur - 1; e <= cur; e++) {
            if (!_seen[e]) {
                _seen[e] = true;
                _epochs.push(e);
                ghostTotal[e] = registry.totalDeclaredMbpsAtEpoch(e);
            }
            for (uint256 i = 0; i < _lineages.length; i++) {
                for (uint256 j = 0; j < _lineages[i].length; j++) {
                    address op = _lineages[i][j];
                    uint256 w = weight(op, e);
                    if (w > ghostWeight[op][e]) ghostWeight[op][e] = w;
                    if (!_declaredSeen[op][e]) {
                        _declaredSeen[op][e] = true;
                        ghostDeclared[op][e] = registry.declaredMbpsAtEpoch(op, e);
                    }
                }
            }
        }
    }
}

/// @title OperatorRegistry capacity invariants
/// @notice The network capacity sum equals the capacity of every stored run;
///         it covers every participating operator's weight for the current
///         and the last elapsed epoch; a sum or capacity read for an epoch
///         never changes; the registry holds exactly the stored deposits; and
///         one epoch's burn buys at most one epoch's weight, however often an
///         operator moves by `migrate`.
/// forge-config: default.invariant.fail-on-revert = true
contract OperatorRegistryCapacityInvariantTest is Test {
    uint64 internal constant EPOCH = 7 days;
    uint256 internal constant K = 1e9;
    bytes32 internal constant TERMS_HASH = keccak256("decdn operator terms v1");

    Token internal token;
    OperatorRegistry internal registry;
    RegistryCapacityHandler internal handler;
    address internal admin = address(0xA11CE);

    function setUp() public {
        vm.warp(1_800_000_000);
        token = new Token(admin);
        registry = new OperatorRegistry(token, new MockEd25519Verifier(), admin, K, TERMS_HASH);

        uint256[] memory pks = new uint256[](3);
        for (uint256 i = 0; i < pks.length; i++) {
            pks[i] = 0x0A7000 + i;
            _onboard(vm.addr(pks[i]));
        }
        // Begin the campaign inside the operators' first participating epoch.
        vm.warp(block.timestamp + EPOCH);

        handler = new RegistryCapacityHandler(registry, token, admin, pks);
        vm.prank(admin);
        token.transfer(address(handler), 100_000_000e18);
        targetContract(address(handler));
    }

    /// @dev Declare, fund and register: the operator joins from the next
    ///      epoch with a deposit that covers about ten epochs at 100 Mbps.
    function _onboard(address op) internal {
        vm.prank(admin);
        token.transfer(op, 1000e18);
        vm.startPrank(op);
        token.approve(address(registry), type(uint256).max);
        registry.declareMbps(100);
        registry.fund(op, 1000e18);
        registry.registerNode(keccak256(abi.encode(op)), hex"", "", TERMS_HASH, hex"01");
        vm.stopPrank();
    }

    function _epoch() internal view returns (uint64) {
        return uint64(block.timestamp / EPOCH);
    }

    /// @notice Every capacity-sum write lands at the next epoch, so the sum
    ///         read there equals the capacity of every stored run, lapsed or
    ///         not.
    function invariant_totalEqualsStoredRuns() public view {
        uint256 sum;
        uint256 n = handler.lineageCount();
        for (uint256 i = 0; i < n; i++) {
            address[] memory l = handler.lineage(i);
            for (uint256 j = 0; j < l.length; j++) {
                if (registry.floorMbps(l[j]) != 0) sum += registry.effectiveMbps(l[j]);
            }
        }
        assertEq(registry.totalDeclaredMbpsAtEpoch(_epoch() + 1), sum);
    }

    /// @notice The network sum the governor sizes quorum and the share cap
    ///         from never falls below the weight it must hold: in the current
    ///         and the last elapsed epoch, the participating addresses'
    ///         capacity sums to at most `totalDeclaredMbpsAtEpoch`.
    function invariant_participatingWeightWithinTotal() public view {
        uint64 cur = _epoch();
        for (uint64 e = cur - 1; e <= cur; e++) {
            uint256 sum;
            uint256 n = handler.lineageCount();
            for (uint256 i = 0; i < n; i++) {
                address[] memory l = handler.lineage(i);
                for (uint256 j = 0; j < l.length; j++) {
                    sum += handler.weight(l[j], e);
                }
            }
            assertLe(sum, registry.totalDeclaredMbpsAtEpoch(e));
        }
    }

    /// @notice A vote snapshot never moves: the network sum and each
    ///         address's capacity for an epoch the handler read stay what it
    ///         first read.
    function invariant_readEpochsNeverChange() public view {
        uint64[] memory es = handler.epochs();
        uint256 n = handler.lineageCount();
        for (uint256 e = 0; e < es.length; e++) {
            assertEq(registry.totalDeclaredMbpsAtEpoch(es[e]), handler.ghostTotal(es[e]), "a network sum changed");
            for (uint256 i = 0; i < n; i++) {
                address[] memory l = handler.lineage(i);
                for (uint256 j = 0; j < l.length; j++) {
                    // An address the handler met after this epoch has no
                    // reading for it; its capacity there is still 0.
                    assertEq(
                        registry.declaredMbpsAtEpoch(l[j], es[e]),
                        handler.ghostDeclared(l[j], es[e]),
                        "an address's capacity changed"
                    );
                }
            }
        }
    }

    /// @notice Charges burn in the call that settles them, so the registry
    ///         holds exactly the stored deposits.
    function invariant_balanceEqualsDeposits() public view {
        uint256 sum;
        uint256 n = handler.lineageCount();
        for (uint256 i = 0; i < n; i++) {
            address[] memory l = handler.lineage(i);
            for (uint256 j = 0; j < l.length; j++) {
                (uint256 dep,) = registry.depositOf(l[j]);
                sum += dep;
            }
        }
        assertEq(token.balanceOf(address(registry)), sum);
    }

    /// @notice One epoch's burn buys one epoch's weight: for every epoch the
    ///         handler observed, at most one address of a migrate chain was
    ///         seen to hold weight for it, so the weights seen sum to no more
    ///         than the largest of them.
    function invariant_migrateChainWeightWithinOne() public view {
        uint64[] memory es = handler.epochs();
        uint256 n = handler.lineageCount();
        for (uint256 e = 0; e < es.length; e++) {
            for (uint256 i = 0; i < n; i++) {
                address[] memory l = handler.lineage(i);
                uint256 sum;
                uint256 top;
                for (uint256 j = 0; j < l.length; j++) {
                    uint256 w = handler.ghostWeight(l[j], es[e]);
                    sum += w;
                    if (w > top) top = w;
                }
                assertLe(sum, top, "a migrate chain held weight twice for one epoch");
            }
        }
    }
}
