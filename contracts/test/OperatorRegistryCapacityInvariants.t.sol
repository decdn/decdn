// SPDX-License-Identifier: MIT
pragma solidity 0.8.28;

import { Test } from "forge-std/Test.sol";

import { OperatorRegistry } from "../src/OperatorRegistry.sol";
import { Token } from "../src/Token.sol";

import { MockEd25519Verifier } from "./mocks/MockEd25519Verifier.sol";

/// @notice Drives one `OperatorRegistry` through random sequences of
///         self-funds, third-party funds, withdrawals, declarations,
///         rejoins, re-registrations, deregistrations, migrations, pokes,
///         `k` and floor steps, and time. Each operator is a lineage: the
///         addresses it moves through by `migrate`, newest last.
/// @dev    After every action the handler reads the vote weight each address
///         holds for the last fully elapsed epoch, the epoch
///         `DecdnGovernor` reads, and keeps the largest it saw per address
///         and epoch.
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

    /// The elapsed epochs the handler read weights for, in order.
    uint64[] internal _epochs;
    /// The largest weight an address was seen to hold for an epoch.
    mapping(address operator => mapping(uint64 epoch => uint256)) public ghostWeight;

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
    ///         share cap and tenure ramp: its declared capacity while it
    ///         participates, else 0.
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
        try registry.fund(op, amount) { } catch { }
    }

    /// @notice A withdrawal that may leave the deposit short of the next
    ///         epoch, so the run lapses.
    function withdraw(uint256 seed, uint256 amount) external observed {
        (, address op) = _head(seed);
        (uint256 dep,) = registry.depositOf(op);
        if (dep == 0) return;
        amount = bound(amount, 1, dep);
        vm.prank(op);
        try registry.withdraw(amount, address(this)) { } catch { }
    }

    function declare(uint256 seed, uint256 mbps) external observed {
        (, address op) = _head(seed);
        mbps = bound(mbps, 0, 1000);
        vm.prank(op);
        registry.declareMbps(mbps);
    }

    function rejoin(uint256 seed) external observed {
        (, address op) = _head(seed);
        vm.prank(op);
        try registry.rejoin() { } catch { }
    }

    function deregister(uint256 seed) external observed {
        (, address op) = _head(seed);
        vm.prank(op);
        try registry.deregisterNode() { } catch { }
    }

    /// @notice Register a lineage's newest address again under a fresh
    ///         NodeId, which may start a run.
    function reregister(uint256 seed) external observed {
        (, address op) = _head(seed);
        bytes32 nodeId = keccak256(abi.encode(op, ++_nodeNonce));
        vm.prank(op);
        try registry.registerNode(nodeId, hex"", "", TERMS_HASH, hex"01") { } catch { }
    }

    /// @notice Move a lineage's registration to a fresh address that signs
    ///         the acceptance.
    function migrate(uint256 seed) external observed {
        (uint256 i, address from) = _head(seed);
        uint256 pk = _nextPk++;
        address to = vm.addr(pk);
        (uint8 v, bytes32 r, bytes32 s) = vm.sign(pk, registry.migrationDigest(from, to));
        vm.prank(from);
        try registry.migrate(to, abi.encodePacked(r, s, v)) {
            _lineages[i].push(to);
        } catch { }
    }

    /// @notice Settle a subset of every address the handler knows, picked
    ///         by the bits of `mask`, in one batch.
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

    function scaleK(uint256 bps) external observed {
        bps = bound(bps, 5000, 12_000);
        vm.prank(admin);
        try registry.scaleK(bps, _epoch()) { } catch { }
    }

    function setMinDeclaredMbps(uint256 newMin) external observed {
        newMin = bound(newMin, 100, 1000);
        vm.prank(admin);
        registry.setMinDeclaredMbps(newMin);
    }

    /// @notice Advance time: three in four steps stay near the current
    ///         epoch, so several actions share it; the rest cross into a
    ///         later one.
    function warp(uint256 secs) external observed {
        uint256 step = secs % 4 == 0 ? bound(secs, 7 days, 2 * 7 days) : bound(secs, 1 hours, 1 days);
        vm.warp(block.timestamp + step);
    }

    // -----------------------------------------------------------------
    // Ghost bookkeeping
    // -----------------------------------------------------------------

    /// @dev Record each address's weight for the last fully elapsed epoch.
    function _observe() internal {
        uint64 e = _epoch() - 1;
        if (_epochs.length == 0 || _epochs[_epochs.length - 1] != e) _epochs.push(e);
        for (uint256 i = 0; i < _lineages.length; i++) {
            for (uint256 j = 0; j < _lineages[i].length; j++) {
                address op = _lineages[i][j];
                uint256 w = weight(op, e);
                if (w > ghostWeight[op][e]) ghostWeight[op][e] = w;
            }
        }
    }
}

/// @title OperatorRegistry capacity invariants
/// @notice The network capacity sum equals the capacity of every stored run;
///         it covers every participating operator's weight for the current
///         and the last elapsed epoch; and one epoch's burn buys at most one
///         epoch's weight, however often an operator moves by `migrate`.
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
        // Start every run inside the operators' first participating epoch.
        vm.warp(block.timestamp + EPOCH);

        handler = new RegistryCapacityHandler(registry, token, admin, pks);
        vm.prank(admin);
        token.transfer(address(handler), 100_000_000e18);
        targetContract(address(handler));
    }

    /// @dev Declare, fund and register: the operator joins from the next
    ///      epoch with a deposit that lasts a few epochs.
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

    /// @notice From the next epoch on, every write has landed: the sum is
    ///         the capacity of every stored run, lapsed or not.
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

    /// @notice Quorum never falls below the weight it must cover: in the
    ///         current and the last elapsed epoch, the participating
    ///         operators' declared capacity fits in the network sum.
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

    /// @notice One epoch's burn buys one epoch's weight: for every elapsed
    ///         epoch, at most one address of a migrate chain was ever seen
    ///         to hold weight for it, so the weights seen sum to no more than
    ///         the largest of them.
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
