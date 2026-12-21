// SPDX-License-Identifier: MIT
pragma solidity 0.8.28;

import { Test } from "forge-std/Test.sol";
import { console2 } from "forge-std/console2.sol";
import { TimelockController } from "@openzeppelin/contracts/governance/TimelockController.sol";
import { Math } from "@openzeppelin/contracts/utils/math/Math.sol";

import { OperatorRegistry } from "../src/OperatorRegistry.sol";
import { Token } from "../src/Token.sol";

import { TestableDecdnGovernor } from "./DecdnGovernor.t.sol";

/// @notice Drives one `OperatorRegistry` through random sequences of
///         self-funds, third-party funds, withdrawals, declarations, rejoins,
///         re-registrations, NodeId rotations and shared NodeId claims,
///         deregistrations, migrations, pokes, `k` and floor steps, and time.
///         Each operator is a lineage: the addresses it moves through by
///         `migrate`, newest last.
/// @dev    After every action the handler reads the uncapped weight
///         (`weight`) each address holds for the current and the last fully
///         elapsed epoch, and keeps the largest it saw per address and epoch.
///         No action moves time more than two epochs, so these reads cover
///         every epoch. It also records the network sum and each address's
///         capacity for those epochs the first time it reads them, and tallies
///         the TOKEN sent in for each lineage and the TOKEN it withdraws. A call
///         the handler expects to succeed is made bare, so a revert fails the
///         campaign; a call it expects to fail names the error.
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
    /// The current epoch at the last observation, once `_observedOnce`.
    uint64 internal _lastObserved;
    bool internal _observedOnce;
    mapping(uint64 epoch => bool) internal _seen;
    /// The largest weight an address was seen to hold for an epoch.
    mapping(address operator => mapping(uint64 epoch => uint256)) public ghostWeight;
    /// The network sum for an epoch, as first read.
    mapping(uint64 epoch => uint256) public ghostTotal;
    /// An address's capacity for an epoch, as first read.
    mapping(address operator => mapping(uint64 epoch => uint256)) public ghostDeclared;
    mapping(address operator => mapping(uint64 epoch => bool)) internal _declaredSeen;

    /// TOKEN sent into the registry for each lineage: its setUp fund, every
    /// fund to one of its addresses from itself or a third party, and every
    /// `migrate` pre-fund of its new address.
    mapping(uint256 lineage => uint256) public ghostIn;
    /// TOKEN each lineage withdrew from the registry.
    mapping(uint256 lineage => uint256) public ghostOut;
    /// Set when a third-party fund started a run on an address that held
    /// none.
    bool public ghostThirdPartyStartedRun;
    /// Set when a withdrawal ended a run that the rest of the deposit covers,
    /// or kept one that it does not cover.
    bool public ghostWithdrawEndWrong;
    /// Set when a raise left a run whose deposit does not cover its next
    /// epoch at the rate of that call.
    bool public ghostUncoveredRaise;

    /// The epoch of the handler's last `k` step call, and `k` at that
    /// epoch's first call. A reverted step leaves `k` unchanged, so this is
    /// the base the registry checks the step against.
    uint64 internal _kEpoch;
    uint256 internal _kAtEpochStart;

    /// Successful calls per action, to show the campaign reaches each path.
    uint256 public migrations;
    uint256 public rejoins;
    uint256 public reregistrations;
    uint256 public sharedClaims;
    uint256 public kSteps;
    uint256 public earlyEnds;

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
            ghostIn[i] = 1000e18;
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
        (uint256 i, address op) = _head(seed);
        amount = bound(amount, 1, 3000e18);
        ghostIn[i] += amount;
        token.transfer(op, amount);
        vm.startPrank(op);
        token.approve(address(registry), amount);
        registry.fund(op, amount);
        vm.stopPrank();
    }

    /// @notice A fund from a third party, which never starts a run. It
    ///         reverts when it targets a retired address, or when it adds less
    ///         than one epoch's burn. The fund settles first, so an operator
    ///         whose run lapsed is priced as one with no run.
    function fundOther(uint256 seed, uint256 amount) external observed {
        uint256 i = seed % _lineages.length;
        address[] storage l = _lineages[i];
        address op = l[uint256(keccak256(abi.encode(seed))) % l.length];
        amount = bound(amount, 1, 3000e18);
        token.approve(address(registry), amount);
        bool retired = registry.migratedTo(op) != address(0);
        bool noRun = registry.floorMbps(op) == 0;
        uint256 minimum =
            registry.participatingSince(op) == 0 ? _joinCost(op) : registry.effectiveMbps(op) * _nextRate();
        bool short = amount < minimum;
        if (retired) {
            vm.expectPartialRevert(OperatorRegistry.AddressMigrated.selector);
        } else if (short) {
            vm.expectRevert(abi.encodeWithSelector(OperatorRegistry.TopUpBelowOneEpoch.selector, amount, minimum));
        }
        registry.fund(op, amount);
        if (retired || short) return;
        ghostIn[i] += amount;
        if (noRun && (registry.floorMbps(op) != 0 || registry.participatingSince(op) != 0)) {
            ghostThirdPartyStartedRun = true;
        }
    }

    /// @notice A withdrawal from the settled deposit, which may leave it
    ///         short of the next epoch, so the run ends in the same call: a
    ///         started run lapses, and one that has not started ends early.
    ///         With an empty deposit it asks for one unit, which reverts.
    function withdraw(uint256 seed, uint256 amount) external observed {
        (uint256 i, address op) = _head(seed);
        uint256 dep = registry.projectedDeposit(op);
        if (dep == 0) {
            vm.expectRevert(abi.encodeWithSelector(OperatorRegistry.InsufficientDeposit.selector, 1, 0));
            vm.prank(op);
            registry.withdraw(1, address(this));
            return;
        }
        amount = bound(amount, 1, dep);
        ghostOut[i] += amount;
        uint64 since = registry.participatingSince(op);
        bool live = since != 0;
        bool pending = since > _epoch();
        bool covered = dep - amount >= registry.effectiveMbps(op) * _nextRate();
        vm.prank(op);
        registry.withdraw(amount, address(this));
        if (!live) return;
        bool kept = registry.participatingSince(op) != 0;
        if (kept != covered) ghostWithdrawEndWrong = true;
        if (pending && !kept) earlyEnds++;
    }

    /// @notice A declaration. During a run, a raise that the settled deposit
    ///         does not cover for one epoch at the live rate reverts.
    function declare(uint256 seed, uint256 mbps) external observed {
        (, address op) = _head(seed);
        mbps = bound(mbps, 0, 1000);
        bool raise;
        if (registry.participatingSince(op) != 0) {
            uint256 floor = registry.floorMbps(op);
            uint256 newFloor = Math.min(floor, registry.minDeclaredMbps());
            uint256 oldD = Math.max(registry.declaredMbps(op), floor);
            uint256 newD = Math.max(mbps, newFloor);
            uint256 dep = registry.projectedDeposit(op);
            raise = newD > oldD;
            if (raise && dep < newD * _nextRate()) {
                raise = false;
                vm.expectRevert(
                    abi.encodeWithSelector(OperatorRegistry.InsufficientDeposit.selector, newD * _nextRate(), dep)
                );
            }
        }
        vm.prank(op);
        registry.declareMbps(mbps);
        // Only a raise that lands needs cover: a run that earlier charges left short
        // lapses at the next settlement.
        if (raise) _checkCovered(op);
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

    /// @notice Register an unregistered lineage head again, which may start a
    ///         run. It registers under the NodeId it claims; one time in three
    ///         it first claims a fresh one with `bindNodeId`. A registered
    ///         head reverts.
    function reregister(uint256 seed) external observed {
        (, address op) = _head(seed);
        bytes32 nodeId = registry.addressToNodeId(op);
        if (registry.isRegistered(op)) {
            vm.expectRevert(OperatorRegistry.NodeAlreadyRegistered.selector);
            vm.prank(op);
            registry.registerNode(nodeId, hex"", "", TERMS_HASH);
            return;
        }
        if (uint256(keccak256(abi.encode(seed))) % 3 == 0) {
            nodeId = keccak256(abi.encode(op, ++_nodeNonce));
            vm.prank(op);
            registry.bindNodeId(nodeId);
        }
        vm.prank(op);
        registry.registerNode(nodeId, hex"", "", TERMS_HASH);
        reregistrations++;
    }

    /// @notice Move a lineage's registration to a fresh address that signs
    ///         the acceptance. One time in two a third party funds the target
    ///         of a live move first, with one epoch's burn or more, so the
    ///         move merges a deposit the target already holds.
    function migrate(uint256 seed, uint256 preFund) external observed {
        (uint256 i, address from) = _head(seed);
        uint256 pk = _nextPk++;
        address to = vm.addr(pk);
        bool active = registry.isRegistered(from);
        if (active && uint256(keccak256(abi.encode(preFund))) % 2 == 0) {
            uint256 minimum = _joinCost(to);
            preFund = bound(preFund, minimum, minimum + 3000e18);
            ghostIn[i] += preFund;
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

    /// @notice Claim the NodeId the head of lineage `targetSeed` claims, as
    ///         the head of lineage `seed`, which may be the same address. The
    ///         claim leaves both heads' registrations and runs as they were.
    function shareClaim(uint256 seed, uint256 targetSeed) external observed {
        (, address op) = _head(seed);
        (, address holder) = _head(targetSeed);
        bytes32 nodeId = registry.addressToNodeId(holder);
        vm.prank(op);
        registry.bindNodeId(nodeId);
        sharedClaims++;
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

    /// @notice A `k` step. Steps in one epoch share the 50%-120% band of
    ///         `k` at the epoch's first step, so a step past it reverts.
    function scaleK(uint256 bps) external observed {
        bps = bound(bps, 5000, 12_000);
        uint64 cur = _epoch();
        if (_kEpoch != cur) {
            _kEpoch = cur;
            _kAtEpochStart = registry.k();
        }
        uint256 base = _kAtEpochStart;
        uint256 scaled = registry.k() * bps;
        uint256 newK = scaled / 10_000;
        bool out = newK == 0 || scaled < base * 5000 || scaled > base * 12_000;
        if (out) {
            vm.expectRevert(abi.encodeWithSelector(OperatorRegistry.KStepOutOfBounds.selector, newK, base));
        } else {
            kSteps++;
        }
        vm.prank(admin);
        registry.scaleK(bps, cur);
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
        return (mbps > floor ? mbps : floor) * _nextRate();
    }

    /// @dev The burn per Mbps the next epoch is priced at.
    function _nextRate() internal view returns (uint256) {
        return registry.k() * token.totalSupply() / 1e18;
    }

    /// @dev After a raise, a run that `op` holds has a deposit that covers its
    ///      next epoch at the live rate. The check runs right after the call,
    ///      so a later `k` step or charge cannot make it fail: those lapses
    ///      wait for a settlement.
    function _checkCovered(address op) internal {
        if (registry.floorMbps(op) == 0) return;
        if (registry.projectedDeposit(op) < registry.effectiveMbps(op) * _nextRate()) ghostUncoveredRaise = true;
    }

    // -----------------------------------------------------------------
    // Ghost bookkeeping
    // -----------------------------------------------------------------

    /// @dev Read each address's weight for the current and the last fully
    ///      elapsed epoch, and record each sum and capacity read for the first
    ///      time. The last observation read the two epochs up to its own, so
    ///      every epoch is read once time moves at most two epochs between
    ///      observations, which this asserts. Every write lands at the next
    ///      epoch, except the 0 `migrate` writes for its fresh target at the
    ///      current one, which lands before the handler first reads the
    ///      target; so both values are final when read.
    function _observe() internal {
        uint64 cur = _epoch();
        if (_observedOnce) assertLe(cur - _lastObserved, 2, "a warp skipped an epoch the cost check needs");
        _observedOnce = true;
        _lastObserved = cur;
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
///         never changes; the registry holds exactly the stored deposits;
///         one epoch's burn buys at most one epoch's weight, however often an
///         operator moves by `migrate`; every lineage burned exactly the
///         cost of the weight it was seen to hold; a third-party fund never starts a run;
///         a withdrawal ends exactly the runs the rest of the deposit does
///         not cover, and a raise never leaves a run uncovered;
///         an unregistered address holds no run; the list nodes page holds
///         exactly the stored runs; and the governor gives each
///         operator exactly its capped, tenure-ramped weight from the last
///         elapsed epoch.
/// forge-config: default.invariant.fail-on-revert = true
contract OperatorRegistryCapacityInvariantTest is Test {
    uint64 internal constant EPOCH = 7 days;
    uint256 internal constant K = 1e9;
    /// @dev Mirror `DecdnGovernor`'s internal `BITS_PER_MBIT` and
    ///      `SECONDS_PER_MONTH`.
    uint256 internal constant BITS_PER_MBIT = 1_000_000;
    uint256 internal constant SECONDS_PER_MONTH = 30 days;
    uint256 internal constant BPS = 10_000;
    bytes32 internal constant TERMS_HASH = keccak256("decdn operator terms v1");

    Token internal token;
    OperatorRegistry internal registry;
    RegistryCapacityHandler internal handler;
    TestableDecdnGovernor internal governor;
    address internal admin = address(0xA11CE);

    function setUp() public {
        vm.warp(1_800_000_000);
        token = new Token(admin);
        registry = new OperatorRegistry(token, admin, K, TERMS_HASH);
        address[] memory none = new address[](0);
        governor = new TestableDecdnGovernor(registry, new TimelockController(0, none, none, address(this)));
        // The shortest ramp, so that a campaign runs past its window.
        governor.pushAgeRampMonthsForTest(1);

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
        registry.registerNode(keccak256(abi.encode(op)), hex"", "", TERMS_HASH);
        vm.stopPrank();
    }

    function _epoch() internal view returns (uint64) {
        return uint64(block.timestamp / EPOCH);
    }

    /// @dev Forge runs one campaign per `invariant_*` function, so every
    ///      invariant asserts every handler flag: a flag set in any campaign
    ///      fails it.
    function _assertGhosts() internal view {
        assertFalse(handler.ghostThirdPartyStartedRun(), "a third-party fund started a run");
        assertFalse(handler.ghostWithdrawEndWrong(), "a withdrawal ended a covered run or kept an uncovered one");
        assertFalse(handler.ghostUncoveredRaise(), "a raise left a run its deposit does not cover");
    }

    /// @notice Every capacity-sum write lands at the next epoch, so the sum
    ///         read there equals the capacity of every stored run, lapsed or
    ///         not.
    function invariant_totalEqualsStoredRuns() public view {
        _assertGhosts();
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
        _assertGhosts();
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
        _assertGhosts();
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
        _assertGhosts();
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
        _assertGhosts();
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

    /// @notice Charges burn exactly what the weight costs: for each lineage,
    ///         the TOKEN sent in for it, less what it withdrew and what it
    ///         still holds, equals the cost of the weight seen for each
    ///         observed epoch at that epoch's rate.
    function invariant_weightIsPaidFor() public view {
        _assertGhosts();
        uint64[] memory es = handler.epochs();
        uint256 n = handler.lineageCount();
        for (uint256 i = 0; i < n; i++) {
            address[] memory l = handler.lineage(i);
            uint256 held;
            uint256 cost;
            for (uint256 j = 0; j < l.length; j++) {
                held += registry.projectedDeposit(l[j]);
                for (uint256 e = 0; e < es.length; e++) {
                    uint256 rate = registry.cumulativeRate(es[e]) - registry.cumulativeRate(es[e] - 1);
                    cost += handler.ghostWeight(l[j], es[e]) * rate;
                }
            }
            assertEq(
                handler.ghostIn(i) - handler.ghostOut(i) - held,
                cost,
                "a lineage's burn differs from the cost of the weight it held"
            );
        }
    }

    function invariant_noThirdPartyRunStart() public view {
        _assertGhosts();
        assertFalse(handler.ghostThirdPartyStartedRun(), "a third-party fund started a run");
    }

    /// @notice An unregistered address holds no run: deregistration ends the
    ///         run, and a migration moves it to the new address.
    function invariant_unregisteredHoldsNoRun() public view {
        _assertGhosts();
        uint256 n = handler.lineageCount();
        for (uint256 i = 0; i < n; i++) {
            address[] memory l = handler.lineage(i);
            for (uint256 j = 0; j < l.length; j++) {
                if (!registry.isRegistered(l[j])) {
                    assertEq(registry.floorMbps(l[j]), 0, "an unregistered address runs");
                }
            }
        }
    }

    /// @notice `getParticipatingNodes` lists every address that holds a stored
    ///         run, lapsed or not, once, and nothing else.
    function invariant_listHoldsExactlyTheStoredRuns() public view {
        _assertGhosts();
        uint256 count = registry.getParticipatingNodeCount();
        (OperatorRegistry.NodeInfo[] memory page,,,) = registry.getParticipatingNodes(0, count);
        assertEq(page.length, count);
        uint256 runs;
        uint256 n = handler.lineageCount();
        for (uint256 i = 0; i < n; i++) {
            address[] memory l = handler.lineage(i);
            for (uint256 j = 0; j < l.length; j++) {
                if (registry.floorMbps(l[j]) == 0) continue;
                runs++;
                uint256 hits;
                for (uint256 p = 0; p < count; p++) {
                    if (page[p].ethAddress == l[j]) hits++;
                }
                assertEq(hits, 1, "a stored run is not listed once");
            }
        }
        assertEq(runs, count, "the list holds an address with no run");
    }

    /// @notice The governor's weight is exactly the capacity the operator
    ///         paid for in the last elapsed epoch, capped at its share of the
    ///         others' capacity, with each unit ramped over the time the
    ///         operator paid for it in its run, and 0 when it did not
    ///         participate there.
    function invariant_governorWeightExact() public view {
        _assertGhosts();
        uint256 n = handler.lineageCount();
        for (uint256 i = 0; i < n; i++) {
            address[] memory l = handler.lineage(i);
            for (uint256 j = 0; j < l.length; j++) {
                assertEq(
                    governor.getVotes(l[j], block.timestamp),
                    _expectedVotes(l[j]),
                    "the governor's weight differs from the capped, ramped capacity paid for"
                );
            }
        }
    }

    /// @dev ADR 036 § Formula, rebuilt from registry reads: for `e` the last
    ///      elapsed epoch, `capped = min(own, others × capBps / (10_000 −
    ///      capBps))` in bit/s, and the weight is the smaller of `capped` and
    ///      the same expression for each epoch, summed over the seconds of the
    ///      run in the last `ageRampMonths`, divided by the ramp length; 0
    ///      unless `op` participates in `e`.
    function _expectedVotes(address op) internal view returns (uint256) {
        uint64 last = _epoch() - 1;
        if (!registry.isParticipating(op, last)) return 0;
        return _expectedRamped(op, _expectedCapped(op, last));
    }

    /// @dev `min(own, others × capBps / (10_000 − capBps))` in epoch `e`.
    function _expectedCapped(address op, uint64 e) internal view returns (uint256) {
        uint256 own = registry.declaredMbpsAtEpoch(op, e) * BITS_PER_MBIT;
        uint256 total = registry.totalDeclaredMbpsAtEpoch(e) * BITS_PER_MBIT;
        uint256 others = total > own ? total - own : 0;
        uint256 capBps = governor.voteCapBps();
        return Math.min(own, others * capBps / (BPS - capBps));
    }

    /// @dev The smaller of `capped` and each epoch's own capped capacity,
    ///      ramped over the run of `op`, one epoch at a time from its
    ///      first.
    function _expectedRamped(address op, uint256 capped) internal view returns (uint256) {
        uint64 since = registry.participatingSince(op);
        if (since == 0) return 0;
        uint256 horizon = governor.ageRampMonths() * SECONDS_PER_MONTH;
        uint256 opens = block.timestamp - horizon;
        uint256 sum;
        for (uint64 e = since; e <= _epoch(); e++) {
            uint256 lo = Math.max(uint256(e) * EPOCH, opens);
            uint256 hi = Math.min((uint256(e) + 1) * EPOCH, block.timestamp);
            if (hi > lo) sum += (hi - lo) * Math.min(capped, _expectedCapped(op, e));
        }
        return sum / horizon;
    }

    /// @notice Log how far the campaign reached, for `-vv` runs. A short
    ///         run that misses a path is normal, so nothing is asserted.
    function afterInvariant() public view {
        console2.log("migrations", handler.migrations());
        console2.log("rejoins", handler.rejoins());
        console2.log("reregistrations", handler.reregistrations());
        console2.log("sharedClaims", handler.sharedClaims());
        console2.log("kSteps", handler.kSteps());
        console2.log("earlyEnds", handler.earlyEnds());
    }
}
