// SPDX-License-Identifier: MIT
pragma solidity 0.8.28;

import { Test } from "forge-std/Test.sol";
import { console2 } from "forge-std/console2.sol";
import { Math } from "@openzeppelin/contracts/utils/math/Math.sol";
import { Pausable } from "@openzeppelin/contracts/utils/Pausable.sol";

import { PaymentPool } from "../src/PaymentPool.sol";
import { PaymentPoolBase } from "../src/PaymentPoolBase.sol";
import { SunsettingPausable } from "../src/SunsettingPausable.sol";
import { ITokenMessengerV2 } from "../src/interfaces/ICctpV2.sol";
import { MockTokenMessengerV2 } from "./mocks/MockCctp.sol";
import { MintableUSDC } from "./mocks/MintableUSDC.sol";

/// @notice Drives one `PaymentPool` through random sequences of opens,
///         top-ups, issuer changes, signed redemptions, sweeps, closes,
///         reclaims, pauses and time. The handler holds every owner, issuer
///         and signer key, so it signs real capabilities and vouchers.
/// @dev    After every action the handler compares each tracked
///         authorization, lane and pool status with the value it saw last,
///         and sets a ghost flag when one moved backward. Each redemption
///         predicts every voucher's exact payment and checks what its own
///         claims may and may not change, and each payout checks who received
///         what. The handler keeps its own copy of each issuer's window and of
///         the pause, so the key and pause predictions never read the answer
///         they check; the status, deadline and payment predictions read the
///         pool record, lane and terms before the call. A call the handler expects to succeed is
///         made bare, so a revert fails the campaign; a call it expects to
///         fail names the error.
contract PaymentPoolHandler is Test {
    bytes32 internal constant CAPABILITY_TYPEHASH =
        keccak256("Capability(address signer,uint256 spendingCap,bytes32 poolId,uint64 expiry)");
    bytes32 internal constant VOUCHER_TYPEHASH = keccak256(
        "Voucher(bytes32 poolId,address signer,address provider,uint256 amount,uint256 bytesDelivered,bytes32 chainRoot,uint256 chunkPrice)"
    );
    /// @dev Mirrors `PaymentPoolBase.CHUNK_BYTES` (internal).
    uint256 internal constant CHUNK_BYTES = 1_048_576;
    /// @dev Most pools the handler opens, so the per-action monotonicity scan
    ///      stays cheap.
    uint256 internal constant MAX_POOLS = 12;
    /// @dev Where `MockTokenMessengerV2.lastMessage` holds the hook data: the
    ///      148-byte header, then the burn body's 228-byte fixed part.
    uint256 internal constant HOOK_OFFSET = 148 + 228;

    PaymentPool internal pool;
    /// @dev `pool.pauser()`, read once: a view call between `expectRevert`
    ///      and the call it targets would take the expectation.
    address internal immutable _pauser;
    MintableUSDC internal usdc;
    MockTokenMessengerV2 internal messenger;

    uint256[] internal _ownerPks;
    uint256[] internal _issuerPks;
    uint256[] internal _signerPks;
    address[] internal _signers;
    address[] internal _providers;
    bytes32[] internal _poolIds;

    /// Each issuer's `validUntil`, as `setIssuer` and `revokeIssuer` set it.
    mapping(bytes32 poolId => mapping(address issuer => uint64)) internal _issuerUntil;
    /// Whether the last `pause` or `unpause` call that succeeded was `pause`.
    /// The pause holds only while this is set and the sunset has not passed.
    bool internal _paused;

    /// Set when a lane's bytes advance differs from its paid share, exceeds
    /// the bytes its voucher claims, or happens with no payment.
    bool public ghostLaneBytesMismatch;
    /// Set when a lane is paid more than its voucher claims. The exact
    /// prediction in `ghostPayMismatch` implies this bound; this flag names
    /// the over-claim case on its own.
    bool public ghostOverpaid;
    /// Set when a voucher's payment differs from the handler's prediction:
    /// `min(claimed − watermark, cap − spent, unspent deposit)` in group order,
    /// or 0 for a voucher the pool must not pay.
    bool public ghostPayMismatch;
    /// Set when `redeemMany` reverted while the pause held.
    bool public ghostPausedRedeemReverted;
    /// Set when a voucher signed by the wrong key moved its lane.
    bool public ghostWrongKeyPaid;
    /// Set when a voucher whose chain does not walk to its signed root moved
    /// its lane.
    bool public ghostBadChainPaid;
    /// Set when a signer's terms after a redemption differ from the terms
    /// its capability, if any, entitles it to.
    bool public ghostTermsMismatch;
    /// Set when a lane or a pool's redeemed total moved while the pool was
    /// closed or past its grace window, or while the signer's terms had
    /// expired.
    bool public ghostPaidWhenClosed;
    /// Set when a payout reached the wrong account or in the wrong amount.
    bool public ghostRecipientMismatch;
    /// Set when an authorization's `cap` or `expiry` decreased.
    bool public ghostAuthShrank;
    /// Set when a lane's `amount` or `bytesDelivered` decreased.
    bool public ghostLaneRegressed;
    /// Set when a pool status moved other than `Open → Closing → Closed`.
    bool public ghostStatusBadMove;

    /// Successful calls per action, to show the campaign reaches each path.
    uint256 public paidRedemptions;
    uint256 public multiPoolBatches;
    uint256 public pausedRedeems;
    uint256 public sweeps;
    uint256 public reclaims;
    uint256 public expiredPauseCalls;

    mapping(bytes32 poolId => mapping(address signer => PaymentPoolBase.Authorization)) internal _lastAuth;
    mapping(bytes32 poolId => mapping(address signer => mapping(address provider => PaymentPoolBase.Lane))) internal
        _lastLane;
    mapping(bytes32 poolId => PaymentPoolBase.Status) internal _lastStatus;

    /// @dev One voucher's inputs, the claim it resolves to, and the state it
    ///      may move.
    struct Redeem {
        bytes32 poolId;
        address signer;
        uint256 signerPk;
        address provider;
        uint64 claimed;
        uint64 claimedBytes;
        bool wrongKey;
        /// The chain does not walk to the signed root.
        bool badChain;
        /// The pool's group is redeemed: it is open, or closing inside its
        /// grace window.
        bool redeemable;
        /// The batch carries a capability for `signer`.
        bool capSent;
        /// That capability's key may sign for the pool now.
        bool keyValid;
        uint64 signedCap;
        uint64 signedExpiry;
        /// The pool's unspent deposit before the call.
        uint64 poolLeft;
        PaymentPoolBase.Lane laneBefore;
        PaymentPoolBase.Authorization authBefore;
    }

    constructor(PaymentPool pool_, MintableUSDC usdc_, MockTokenMessengerV2 messenger_) {
        pool = pool_;
        _pauser = pool_.pauser();
        usdc = usdc_;
        messenger = messenger_;
        for (uint256 i = 0; i < 3; i++) {
            _ownerPks.push(0xA100 + i);
        }
        for (uint256 i = 0; i < 2; i++) {
            _issuerPks.push(0x1550 + i);
            _signerPks.push(0x5160 + i);
            _signers.push(vm.addr(0x5160 + i));
            _providers.push(address(uint160(0xD000 + i)));
        }
    }

    modifier checked() {
        _;
        _checkMonotone();
    }

    /// @notice Whether the pause holds now, by the handler's own model.
    function isPaused() external view returns (bool) {
        return _isPaused();
    }

    function poolIds() external view returns (bytes32[] memory) {
        return _poolIds;
    }

    function signers() external view returns (address[] memory) {
        return _signers;
    }

    function providers() external view returns (address[] memory) {
        return _providers;
    }

    // -----------------------------------------------------------------
    // Actions
    // -----------------------------------------------------------------

    function openPool(uint256 ownerSeed, uint256 deposit) external checked {
        if (_poolIds.length >= MAX_POOLS) return;
        address owner = vm.addr(_ownerPks[ownerSeed % _ownerPks.length]);
        deposit = bound(deposit, 1, 10_000e6);
        usdc.mint(owner, deposit);
        vm.startPrank(owner);
        usdc.approve(address(pool), deposit);
        if (_isPaused()) {
            vm.expectRevert(Pausable.EnforcedPause.selector);
            pool.openPool(uint64(deposit));
            vm.stopPrank();
            return;
        }
        bytes32 poolId = pool.openPool(uint64(deposit));
        vm.stopPrank();
        _poolIds.push(poolId);
    }

    function topUp(uint256 poolSeed, uint256 amount) external checked {
        if (_poolIds.length == 0) return;
        bytes32 poolId = _poolIds[_pickIndex(poolSeed)];
        amount = bound(amount, 1, 5000e6);
        address funder = address(uint160(0xF00D));
        usdc.mint(funder, amount);
        vm.startPrank(funder);
        usdc.approve(address(pool), amount);
        if (_isPaused()) {
            vm.expectRevert(Pausable.EnforcedPause.selector);
        } else if (pool.getPool(poolId).status != PaymentPoolBase.Status.Open) {
            vm.expectRevert(PaymentPoolBase.PoolNotOpen.selector);
        }
        pool.topUp(poolId, uint64(amount));
        vm.stopPrank();
    }

    function setIssuer(uint256 poolSeed, uint256 issuerSeed) external checked {
        if (_poolIds.length == 0) return;
        bytes32 poolId = _poolIds[_pickIndex(poolSeed)];
        address issuer = vm.addr(_issuerPks[issuerSeed % _issuerPks.length]);
        vm.prank(pool.getPool(poolId).owner);
        pool.setIssuer(poolId, issuer);
        _issuerUntil[poolId][issuer] = type(uint64).max;
    }

    function revokeIssuer(uint256 poolSeed, uint256 issuerSeed) external checked {
        if (_poolIds.length == 0) return;
        bytes32 poolId = _poolIds[_pickIndex(poolSeed)];
        address issuer = vm.addr(_issuerPks[issuerSeed % _issuerPks.length]);
        address owner = pool.getPool(poolId).owner;
        bool active = _issuerUntil[poolId][issuer] == type(uint64).max;
        if (!active) vm.expectRevert(PaymentPoolBase.IssuerNotActive.selector);
        vm.prank(owner);
        pool.revokeIssuer(poolId, issuer);
        if (active) _issuerUntil[poolId][issuer] = uint64(block.timestamp) + pool.disputeWindow();
    }

    /// @notice One `redeemMany` call from one provider: one pool group, or
    ///         one time in three two groups on distinct pools. Each group has
    ///         one or two vouchers, one per signer, each with an optional
    ///         capability (none, owner-signed, or signed by an issuer key). A
    ///         voucher is sealed or `PayWord`-chained, sometimes behind the
    ///         watermark, sometimes signed by the wrong key, sometimes with a
    ///         chain that does not walk to its root. Two vouchers on a small
    ///         pool contend for its last funds.
    function redeem(uint256 poolSeed, uint256 actorSeed, uint256 capSeed, uint256 voucherSeed) external checked {
        if (_poolIds.length == 0) return;
        address provider = _providers[actorSeed % _providers.length];
        (Redeem[] memory rs, PaymentPoolBase.PoolBatch[] memory batches) =
            _batches(poolSeed, provider, actorSeed, capSeed, voucherSeed);

        uint256 usdcBefore = usdc.balanceOf(provider);
        uint256 pendingBefore = pool.pending(provider);
        uint64[] memory redeemedBefore = new uint64[](batches.length);
        for (uint256 g = 0; g < batches.length; g++) {
            redeemedBefore[g] = pool.getPool(batches[g].poolId).totalRedeemed;
        }

        uint256 returned;
        bool paused = _isPaused();
        vm.prank(provider);
        if (paused) {
            // `redeemMany` has no pause gate; a revert here is the finding,
            // so it is recorded rather than left to `fail-on-revert`.
            try pool.redeemMany(batches) returns (uint256 r) {
                returned = r;
            } catch {
                ghostPausedRedeemReverted = true;
                return;
            }
        } else {
            returned = pool.redeemMany(batches);
        }

        uint256 paid;
        bytes32 group;
        uint256 left;
        for (uint256 i = 0; i < rs.length; i++) {
            // Each group is one pool; its vouchers draw on one unspent
            // deposit, in order.
            if (i == 0 || rs[i].poolId != group) {
                group = rs[i].poolId;
                left = rs[i].poolLeft;
            }
            uint256 lanePaid = _account(rs[i], left);
            paid += lanePaid;
            left = lanePaid > left ? 0 : left - lanePaid;
        }
        for (uint256 g = 0; g < batches.length; g++) {
            bool moved = pool.getPool(batches[g].poolId).totalRedeemed != redeemedBefore[g];
            if (moved && !_redeemable(batches[g].poolId)) ghostPaidWhenClosed = true;
        }
        _checkRedeemPayout(provider, paid, returned, usdcBefore, pendingBefore);

        if (returned != 0) paidRedemptions++;
        if (batches.length == 2) multiPoolBatches++;
        if (paused) pausedRedeems++;
    }

    /// @dev `redeemMany` returns exactly what the lanes were paid; the
    ///      provider receives `operatorBps` of it, and `pending` accrues the
    ///      rest.
    function _checkRedeemPayout(
        address provider,
        uint256 paid,
        uint256 returned,
        uint256 usdcBefore,
        uint256 pendingBefore
    ) internal {
        uint256 share = paid * pool.operatorBps() / 10_000;
        if (
            returned != paid || usdc.balanceOf(provider) != usdcBefore + share
                || pool.pending(provider) != pendingBefore + (paid - share)
        ) ghostRecipientMismatch = true;
    }

    /// @dev One pool group, or two on distinct pools, of one or two vouchers
    ///      each.
    function _batches(uint256 poolSeed, address provider, uint256 actorSeed, uint256 capSeed, uint256 voucherSeed)
        internal
        view
        returns (Redeem[] memory rs, PaymentPoolBase.PoolBatch[] memory batches)
    {
        uint256 first = _pickIndex(poolSeed);
        bool two = _poolIds.length >= 2 && _sub(actorSeed, 2) % 3 == 0;
        batches = new PaymentPoolBase.PoolBatch[](two ? 2 : 1);
        Redeem[] memory g0;
        (g0, batches[0]) = _group(_poolIds[first], provider, actorSeed, capSeed, voucherSeed);
        if (!two) return (g0, batches);

        uint256 second = (first + 1 + _sub(poolSeed, 1) % (_poolIds.length - 1)) % _poolIds.length;
        Redeem[] memory g1;
        (g1, batches[1]) =
            _group(_poolIds[second], provider, _sub(actorSeed, 3), _sub(capSeed, 3), _sub(voucherSeed, 3));
        rs = new Redeem[](g0.length + g1.length);
        for (uint256 i = 0; i < g0.length; i++) {
            rs[i] = g0[i];
        }
        for (uint256 i = 0; i < g1.length; i++) {
            rs[g0.length + i] = g1[i];
        }
    }

    /// @dev One pool group of one or two vouchers from distinct signers,
    ///      each with an optional capability.
    function _group(bytes32 poolId, address provider, uint256 actorSeed, uint256 capSeed, uint256 voucherSeed)
        internal
        view
        returns (Redeem[] memory rs, PaymentPoolBase.PoolBatch memory batch)
    {
        uint256 n = _sub(actorSeed, 0) % 3 == 0 ? 2 : 1;
        uint256 first = _sub(actorSeed, 1) % _signerPks.length;
        bool redeemable = _redeemable(poolId);
        rs = new Redeem[](n);
        batch.poolId = poolId;
        batch.vouchers = new PaymentPoolBase.LaneVoucher[](n);
        PaymentPoolBase.CapabilityReg[] memory caps = new PaymentPoolBase.CapabilityReg[](n);
        uint256 capCount;
        for (uint256 i = 0; i < n; i++) {
            Redeem memory r = rs[i];
            _fill(r, poolId, provider, _signerPks[(first + i) % _signerPks.length], redeemable);
            PaymentPoolBase.CapabilityReg memory c = _capability(r, _sub(capSeed, i));
            if (r.capSent) caps[capCount++] = c;
            batch.vouchers[i] = _voucher(r, _sub(voucherSeed, i));
        }
        batch.capabilities = new PaymentPoolBase.CapabilityReg[](capCount);
        for (uint256 i = 0; i < capCount; i++) {
            batch.capabilities[i] = caps[i];
        }
    }

    /// @dev The inputs and pre-call state of one voucher on `poolId`.
    function _fill(Redeem memory r, bytes32 poolId, address provider, uint256 signerPk, bool redeemable) internal view {
        r.poolId = poolId;
        r.signerPk = signerPk;
        r.signer = vm.addr(signerPk);
        r.provider = provider;
        r.redeemable = redeemable;
        PaymentPoolBase.Pool memory p = pool.getPool(poolId);
        r.poolLeft = p.deposit - p.totalRedeemed;
        r.laneBefore = pool.getWatermark(poolId, r.signer, provider);
        r.authBefore = pool.getAuthorization(poolId, r.signer);
    }

    /// @notice Sweep a non-empty subset of the operators, picked by the bits
    ///         of `mask`. The bridge payload must carry the pending share of
    ///         each swept operator that has a pending share, as it stood
    ///         before the sweep, in batch order.
    function sweep(uint256 mask) external checked {
        mask = bound(mask, 1, 2 ** _providers.length - 1);
        address[] memory ops = new address[](_providers.length);
        PaymentPoolBase.SweepShare[] memory found = new PaymentPoolBase.SweepShare[](_providers.length);
        uint256 n = 0;
        uint256 k = 0;
        uint256 total = 0;
        for (uint256 i = 0; i < _providers.length; i++) {
            if ((mask / 2 ** i) % 2 == 1) {
                address op = _providers[i];
                ops[n++] = op;
                uint256 amount = pool.pending(op);
                total += amount;
                if (amount != 0) found[k++] = PaymentPoolBase.SweepShare(op, amount);
            }
        }
        address[] memory batch = new address[](n);
        for (uint256 i = 0; i < n; i++) {
            batch[i] = ops[i];
        }
        if (total == 0) {
            vm.expectRevert(PaymentPoolBase.NothingToSweep.selector);
            pool.sweep(batch);
            return;
        }
        pool.sweep(batch);
        sweeps++;

        PaymentPoolBase.SweepShare[] memory want = new PaymentPoolBase.SweepShare[](k);
        for (uint256 i = 0; i < k; i++) {
            want[i] = found[i];
        }
        if (keccak256(_hookData(messenger.lastMessage())) != keccak256(abi.encode(want))) {
            ghostRecipientMismatch = true;
        }
    }

    function closePool(uint256 poolSeed) external checked {
        if (_poolIds.length == 0) return;
        bytes32 poolId = _poolIds[_pickIndex(poolSeed)];
        PaymentPoolBase.Pool memory p = pool.getPool(poolId);
        if (p.status != PaymentPoolBase.Status.Open) vm.expectRevert(PaymentPoolBase.PoolNotOpen.selector);
        vm.prank(p.owner);
        pool.closePool(poolId);
    }

    /// @notice Reclaim a pool. Once it succeeds, the owner, never the
    ///         caller, holds the unspent deposit.
    function reclaim(uint256 poolSeed) external checked {
        if (_poolIds.length == 0) return;
        bytes32 poolId = _poolIds[_pickIndex(poolSeed)];
        PaymentPoolBase.Pool memory p = pool.getPool(poolId);
        // forge-lint: disable-next-line(block-timestamp)
        bool inGrace = block.timestamp < p.disputeDeadline;
        if (p.status != PaymentPoolBase.Status.Closing) {
            vm.expectRevert(PaymentPoolBase.PoolNotClosing.selector);
        } else if (inGrace) {
            vm.expectRevert(PaymentPoolBase.GraceWindowActive.selector);
        } else {
            uint256 ownerBefore = usdc.balanceOf(p.owner);
            pool.reclaim(poolId);
            reclaims++;
            if (usdc.balanceOf(p.owner) != ownerBefore + (p.deposit - p.totalRedeemed)) {
                ghostRecipientMismatch = true;
            }
            return;
        }
        pool.reclaim(poolId);
    }

    /// @notice The pauser pauses inflows on one call in three, so most of a
    ///         campaign runs unpaused and pools still open. It reverts while
    ///         paused, and for good once the pause window has passed.
    function pause(uint256 seed) external checked {
        if (_sub(seed, 0) % 3 != 0) return;
        // forge-lint: disable-next-line(block-timestamp)
        bool expired = block.timestamp > pool.pauseDeadline();
        if (expired) {
            vm.expectRevert(SunsettingPausable.PauseExpired.selector);
            expiredPauseCalls++;
        } else if (_isPaused()) {
            vm.expectRevert(Pausable.EnforcedPause.selector);
        }
        vm.prank(_pauser);
        pool.pause();
        if (!expired) _paused = true;
    }

    /// @notice The pauser lifts a pause. It reverts while not paused,
    ///         which every call past the pause window is.
    function unpause() external checked {
        bool live = _isPaused();
        if (!live) vm.expectRevert(Pausable.ExpectedPause.selector);
        vm.prank(_pauser);
        pool.unpause();
        if (live) _paused = false;
    }

    /// @notice Advance time: three in four steps are short (1 minute to 3
    ///         days); the rest are long (3 to 40 days), past every 48-hour
    ///         grace and issuer window and often past a capability's expiry
    ///         (up to 30 days).
    function warp(uint256 secs) external checked {
        uint256 step = _sub(secs, 0) % 4 == 0 ? bound(secs, 3 days, 40 days) : bound(secs, 1 minutes, 3 days);
        vm.warp(block.timestamp + step);
    }

    /// @notice On one call in sixteen, jump past the pause sunset, which a
    ///         run of short and long steps rarely reaches. From then on the pause
    ///         reads false whatever the last call set, and `pause` reverts.
    function warpPastSunset(uint256 seed) external checked {
        if (_sub(seed, 0) % 16 != 0) return;
        uint256 deadline = pool.pauseDeadline();
        // forge-lint: disable-next-line(block-timestamp)
        if (block.timestamp > deadline) return;
        vm.warp(deadline + 1 + bound(seed, 0, 30 days));
    }

    // -----------------------------------------------------------------
    // Predictions
    // -----------------------------------------------------------------

    /// @dev At least half the time the newest pool, so redemptions build up
    ///      on one pool; otherwise any pool.
    function _pickIndex(uint256 seed) internal view returns (uint256) {
        if (_sub(seed, 0) % 2 == 0) return _poolIds.length - 1;
        return seed % _poolIds.length;
    }

    /// @dev Whether a pool group is redeemed now: the pool is open, or
    ///      closing inside its grace window.
    function _redeemable(bytes32 poolId) internal view returns (bool) {
        PaymentPoolBase.Pool memory p = pool.getPool(poolId);
        if (p.status == PaymentPoolBase.Status.Open) return true;
        // forge-lint: disable-next-line(block-timestamp)
        return p.status == PaymentPoolBase.Status.Closing && block.timestamp < p.disputeDeadline;
    }

    /// @dev Whether the pause holds now: the last pause call paused, and the
    ///      pause window has not passed.
    function _isPaused() internal view returns (bool) {
        // forge-lint: disable-next-line(block-timestamp)
        return _paused && block.timestamp <= pool.pauseDeadline();
    }

    /// @dev The hook data of a `MockTokenMessengerV2` burn message.
    function _hookData(bytes memory m) internal pure returns (bytes memory out) {
        out = new bytes(m.length - HOOK_OFFSET);
        for (uint256 i = 0; i < out.length; i++) {
            out[i] = m[HOOK_OFFSET + i];
        }
    }

    // -----------------------------------------------------------------
    // Signing
    // -----------------------------------------------------------------

    /// @dev Zero or one capability for `r.signer`. One in four sends none, so
    ///      the voucher redeems under terms registered earlier. One in two has
    ///      the owner sign it. One in four has an issuer key sign it, which
    ///      registers while the key is an active issuer or a revoked one
    ///      inside its `validUntil`, and is rejected if the owner never made
    ///      it an issuer. One in eight expires before it lands. Records in `r`
    ///      the signed terms and whether the signing key may sign for the pool
    ///      now, from the handler's own issuer windows.
    function _capability(Redeem memory r, uint256 seed) internal view returns (PaymentPoolBase.CapabilityReg memory c) {
        uint256 mode = seed % 4;
        if (mode == 0) return c;
        r.capSent = true;
        bool byOwner = mode != 3;
        uint256 pk = byOwner ? _ownerPkOf(r.poolId) : _issuerPks[_sub(seed, 1) % _issuerPks.length];
        uint64 until = _issuerUntil[r.poolId][vm.addr(pk)];
        // forge-lint: disable-next-line(block-timestamp)
        r.keyValid = byOwner || (until != 0 && block.timestamp <= until);
        r.signedCap = uint64(bound(_sub(seed, 2), 0, 5000e6));
        r.signedExpiry = _sub(seed, 3) % 8 == 0
            ? uint64(block.timestamp - 1)
            : uint64(block.timestamp + bound(_sub(seed, 4), 1, 30 days));

        bytes32 structHash = keccak256(abi.encode(CAPABILITY_TYPEHASH, r.signer, r.signedCap, r.poolId, r.signedExpiry));
        (bytes32 sr, bytes32 vs) = _signCompact(pk, structHash);
        return PaymentPoolBase.CapabilityReg(r.signer, r.signedCap, r.signedExpiry, sr, vs);
    }

    /// @dev A voucher on `r`'s lane. One in eight presents a cumulative at or
    ///      below the watermark, one in eight presents bytes at or below it,
    ///      one in sixteen is signed by the wrong key, and one in sixteen
    ///      carries a chain that does not walk to its signed root. Records the
    ///      claim the voucher resolves to in `r`.
    ///      A bad chain claims chunks its signer never signed for: the signature
    ///      covers `chainRoot` and `chunkPrice` but not `chainIndex` or the
    ///      preimage, so a raised index or a swapped preimage would claim
    ///      extra chunks if the pool skipped the walk.
    function _voucher(Redeem memory r, uint256 seed) internal view returns (PaymentPoolBase.LaneVoucher memory v) {
        uint256 amountSeed = _sub(seed, 10);
        uint256 bytesSeed = _sub(seed, 11);
        uint256 chainSeed = _sub(seed, 12);
        v.signer = r.signer;
        v.cumulative = amountSeed % 8 == 0
            ? uint64(bound(amountSeed, 0, r.laneBefore.amount))
            : r.laneBefore.amount + uint64(bound(amountSeed, 1, 2000e6));
        v.bytesDelivered = bytesSeed % 8 == 0
            ? uint64(bound(bytesSeed, 0, r.laneBefore.bytesDelivered))
            : r.laneBefore.bytesDelivered + uint64(bound(bytesSeed, 0, 1e12));

        (uint256 chainIndex, uint64 chunkPrice) = _chain(v, chainSeed);
        r.claimed = v.cumulative + uint64(chainIndex) * chunkPrice;
        r.claimedBytes = v.bytesDelivered + uint64(chainIndex * CHUNK_BYTES);

        bytes32 structHash = keccak256(
            abi.encode(
                VOUCHER_TYPEHASH,
                r.poolId,
                r.signer,
                r.provider,
                v.cumulative,
                v.bytesDelivered,
                v.chainRoot,
                uint256(chunkPrice)
            )
        );
        r.wrongKey = _sub(chainSeed, 2) % 16 == 0;
        (v.r, v.vs) = _signCompact(r.wrongKey ? r.signerPk + 1 : r.signerPk, structHash);

        r.badChain = _sub(chainSeed, 3) % 16 == 0;
        if (r.badChain) {
            if (chainIndex != 0 && _sub(chainSeed, 4) % 2 == 0) {
                v.preimage = bytes32(uint256(v.preimage) ^ 1);
            } else {
                v.chainMeter = (uint256(chunkPrice) << 8) | (chainIndex + 1);
            }
        }
    }

    /// @dev A `PayWord` chain of 0-3 links on `v`: a chained voucher claims
    ///      one more chunk, at `chunkPrice`, per link.
    function _chain(PaymentPoolBase.LaneVoucher memory v, uint256 chainSeed)
        internal
        pure
        returns (uint256 chainIndex, uint64 chunkPrice)
    {
        chainIndex = chainSeed % 4;
        if (chainIndex == 0) return (0, 0);
        chunkPrice = uint64(bound(_sub(chainSeed, 1), 0, 5e6));
        v.preimage = keccak256(abi.encode(chainSeed));
        bytes32 walked = v.preimage;
        for (uint256 i = 0; i < chainIndex; i++) {
            walked = keccak256(abi.encodePacked(walked));
        }
        v.chainRoot = walked;
        v.chainMeter = (uint256(chunkPrice) << 8) | chainIndex;
    }

    /// @dev An independent sub-seed: the fuzzer favors small and edge
    ///      values, so fields sliced from one seed would mostly be zero.
    function _sub(uint256 seed, uint256 tag) internal pure returns (uint256) {
        return uint256(keccak256(abi.encode(seed, tag)));
    }

    /// @dev The EIP-712 digest of `structHash` under the pool's domain, built
    ///      independently of the contract.
    function _digest(bytes32 structHash) internal view returns (bytes32) {
        bytes32 domainSeparator = keccak256(
            abi.encode(
                keccak256("EIP712Domain(string name,string version,uint256 chainId,address verifyingContract)"),
                keccak256(bytes("PaymentPool")),
                keccak256(bytes("1")),
                block.chainid,
                address(pool)
            )
        );
        return keccak256(abi.encodePacked("\x19\x01", domainSeparator, structHash));
    }

    /// @dev An EIP-2098 compact signature: `vm.sign` yields a low `s`, so its
    ///      top bit is free for the recovery bit.
    function _signCompact(uint256 pk, bytes32 structHash) internal view returns (bytes32 r, bytes32 vs) {
        (uint8 v, bytes32 r_, bytes32 s) = vm.sign(pk, _digest(structHash));
        r = r_;
        vs = bytes32(uint256(s) | (uint256(v - 27) << 255));
    }

    function _ownerPkOf(bytes32 poolId) internal view returns (uint256) {
        address owner = pool.getPool(poolId).owner;
        for (uint256 i = 0; i < _ownerPks.length; i++) {
            if (vm.addr(_ownerPks[i]) == owner) return _ownerPks[i];
        }
        revert("owner key not held");
    }

    // -----------------------------------------------------------------
    // Ghost bookkeeping
    // -----------------------------------------------------------------

    /// @dev Check one voucher's effect against what its claim allows, and
    ///      return what its lane was paid. `left` is the pool's unspent
    ///      deposit less what earlier vouchers of the group were paid.
    ///      - its terms are exactly the larger of each field over the terms
    ///        before and a capability that can pay, from a key that may sign
    ///        for the pool now, landing in a redeemed group; else unchanged;
    ///      - the lane is paid exactly `_predictPay`;
    ///      - a lane moves only in a redeemed group, before the terms expire;
    ///      - a wrong-key voucher or a bad chain moves nothing;
    ///      - the lane is paid at most the voucher's claim;
    ///      - the bytes advance is the paid share, `bytesDelta × paid /
    ///        desired` against the pre-call watermark, never more than the
    ///        bytes claimed, and zero without a payment.
    function _account(Redeem memory r, uint256 left) internal returns (uint256 paid) {
        PaymentPoolBase.Authorization memory a = pool.getAuthorization(r.poolId, r.signer);
        PaymentPoolBase.Authorization memory want = _checkTerms(r, a);

        PaymentPoolBase.Lane memory before = r.laneBefore;
        PaymentPoolBase.Lane memory after_ = pool.getWatermark(r.poolId, r.signer, r.provider);
        if (after_.amount < before.amount || after_.bytesDelivered < before.bytesDelivered) return 0;
        if (after_.amount - before.amount != _predictPay(r, want, left)) ghostPayMismatch = true;
        uint256 bytesAdvance = after_.bytesDelivered - before.bytesDelivered;
        if (after_.amount == before.amount) {
            if (bytesAdvance != 0) ghostLaneBytesMismatch = true;
            return 0;
        }
        paid = after_.amount - before.amount;
        // forge-lint: disable-next-line(block-timestamp)
        if (!r.redeemable || block.timestamp >= a.expiry) ghostPaidWhenClosed = true;
        if (r.wrongKey) ghostWrongKeyPaid = true;
        if (r.badChain) ghostBadChainPaid = true;
        if (after_.amount > r.claimed) {
            ghostOverpaid = true;
            return paid;
        }
        uint256 desired = r.claimed - before.amount;
        uint256 bytesDelta = r.claimedBytes > before.bytesDelivered ? r.claimedBytes - before.bytesDelivered : 0;
        if (bytesAdvance > bytesDelta || bytesAdvance != Math.mulDiv(bytesDelta, paid, desired)) {
            ghostLaneBytesMismatch = true;
        }
    }

    /// @dev What `r`'s voucher pays, from the terms `want` it redeems under
    ///      and `left` of the pool's deposit: 0 for a wrong key, a bad chain, a
    ///      group the pool does not redeem, missing or expired terms, or a
    ///      claim at or below the watermark; else the least of the claim above
    ///      the watermark, the cap left, and `left`.
    function _predictPay(Redeem memory r, PaymentPoolBase.Authorization memory want, uint256 left)
        internal
        view
        returns (uint256)
    {
        if (r.wrongKey || r.badChain || !r.redeemable) return 0;
        if (want.cap == 0 && want.expiry == 0) return 0;
        // forge-lint: disable-next-line(block-timestamp)
        if (block.timestamp >= want.expiry) return 0;
        if (r.claimed <= r.laneBefore.amount) return 0;
        return Math.min(r.claimed - r.laneBefore.amount, Math.min(want.cap - r.authBefore.spent, left));
    }

    /// @dev The terms a redemption leaves for `r.signer`, which it returns:
    ///      unchanged unless a capability lands that can pay (a group the pool
    ///      redeems, a key valid now, a nonzero cap, an expiry still ahead),
    ///      which raises each field to the larger value. Flags any difference
    ///      from `a`, the terms the pool holds.
    function _checkTerms(Redeem memory r, PaymentPoolBase.Authorization memory a)
        internal
        returns (PaymentPoolBase.Authorization memory want)
    {
        want = r.authBefore;
        // forge-lint: disable-next-line(block-timestamp)
        if (r.redeemable && r.capSent && r.keyValid && r.signedCap != 0 && r.signedExpiry > block.timestamp) {
            if (r.signedCap > want.cap) want.cap = r.signedCap;
            if (r.signedExpiry > want.expiry) want.expiry = r.signedExpiry;
        }
        if (a.cap != want.cap || a.expiry != want.expiry) ghostTermsMismatch = true;
    }

    function _checkMonotone() internal {
        for (uint256 p = 0; p < _poolIds.length; p++) {
            bytes32 poolId = _poolIds[p];
            PaymentPoolBase.Status s = pool.getPool(poolId).status;
            PaymentPoolBase.Status last = _lastStatus[poolId];
            if (s != last && uint8(s) != uint8(last) + 1) ghostStatusBadMove = true;
            _lastStatus[poolId] = s;

            for (uint256 i = 0; i < _signers.length; i++) {
                address signer = _signers[i];
                PaymentPoolBase.Authorization memory a = pool.getAuthorization(poolId, signer);
                PaymentPoolBase.Authorization memory la = _lastAuth[poolId][signer];
                if (a.cap < la.cap || a.expiry < la.expiry) ghostAuthShrank = true;
                _lastAuth[poolId][signer] = a;

                for (uint256 j = 0; j < _providers.length; j++) {
                    PaymentPoolBase.Lane memory w = pool.getWatermark(poolId, signer, _providers[j]);
                    PaymentPoolBase.Lane memory lw = _lastLane[poolId][signer][_providers[j]];
                    if (w.amount < lw.amount || w.bytesDelivered < lw.bytesDelivered) ghostLaneRegressed = true;
                    _lastLane[poolId][signer][_providers[j]] = w;
                }
            }
        }
    }
}

/// @title PaymentPool invariants
/// @notice The pool holds exactly every live pool's unspent deposit plus
///         the unswept protocol share accrued under every operator; each
///         pool's redeemed total is what its signers spent and its lanes were
///         paid; no pool pays out more than its deposit and no signer more
///         than its cap; a capability from the owner or a valid issuer sets
///         exactly the terms it entitles; only the signer's own key moves a
///         lane, and each voucher pays exactly what its claim, terms and the
///         deposit allow; capability terms, lane watermarks and pool status
///         only move forward; a lane's bytes advance only by the share its
///         payment covers; nothing pays from a closed pool, a pool past its
///         grace window, or expired terms; a chain that does not walk to its
///         root never pays; a pause never blocks a redemption; and every
///         payout reaches the right account in the right amount.
/// forge-config: default.invariant.fail-on-revert = true
contract PaymentPoolInvariantTest is Test {
    uint32 internal constant SRC_DOMAIN = 3;
    uint32 internal constant SWEEP_DOMAIN = 0;
    uint32 internal constant DISPUTE_WINDOW = 48 hours;
    uint256 internal constant OPERATOR_BPS = 6000;

    MintableUSDC internal usdc;
    PaymentPool internal pool;
    PaymentPoolHandler internal handler;
    MockTokenMessengerV2 internal messenger;

    function setUp() public {
        vm.warp(1_800_000_000);
        usdc = new MintableUSDC();
        messenger = new MockTokenMessengerV2(SRC_DOMAIN);
        messenger.setRemote(SWEEP_DOMAIN, address(0x7E3));
        pool = new PaymentPool({
            usdc_: usdc,
            tokenMessenger_: ITokenMessengerV2(address(messenger)),
            sweepRecipient_: address(0x5EE9),
            sweepDomain_: SWEEP_DOMAIN,
            disputeWindow_: DISPUTE_WINDOW,
            operatorBps_: OPERATOR_BPS,
            minDeposit_: 0,
            pauser_: address(0xDEAD)
        });
        handler = new PaymentPoolHandler(pool, usdc, messenger);
        targetContract(address(handler));
    }

    /// @dev Forge runs one campaign per `invariant_*` function, so every
    ///      invariant asserts every handler flag: a flag set in any campaign
    ///      fails it.
    function _assertGhosts() internal view {
        assertFalse(handler.ghostLaneBytesMismatch(), "a lane's bytes advance is not its paid share");
        assertFalse(handler.ghostOverpaid(), "a lane was paid past its voucher");
        assertFalse(handler.ghostPayMismatch(), "a voucher paid other than its predicted amount");
        assertFalse(handler.ghostPausedRedeemReverted(), "a redemption reverted while paused");
        assertFalse(handler.ghostWrongKeyPaid(), "a wrong-key voucher moved its lane");
        assertFalse(handler.ghostBadChainPaid(), "a chain that does not walk to its root paid");
        assertFalse(handler.ghostTermsMismatch(), "a signer's terms differ from what its capability entitles");
        assertFalse(handler.ghostPaidWhenClosed(), "a closed pool, a pool past its grace window, or expired terms paid");
        assertFalse(handler.ghostRecipientMismatch(), "a payout reached the wrong account or amount");
        assertFalse(handler.ghostAuthShrank(), "a cap or expiry decreased");
        assertFalse(handler.ghostLaneRegressed(), "a lane watermark decreased");
        assertFalse(handler.ghostStatusBadMove(), "a pool status skipped or reversed");
        assertEq(pool.paused(), handler.isPaused(), "the pause differs from its sunset model");
    }

    function invariant_balanceEqualsLiveDepositsAndPending() public view {
        _assertGhosts();
        bytes32[] memory ids = handler.poolIds();
        uint256 owed;
        for (uint256 i = 0; i < ids.length; i++) {
            PaymentPoolBase.Pool memory p = pool.getPool(ids[i]);
            if (p.status != PaymentPoolBase.Status.Closed) owed += p.deposit - p.totalRedeemed;
        }
        address[] memory ops = handler.providers();
        for (uint256 i = 0; i < ops.length; i++) {
            owed += pool.pending(ops[i]);
        }
        assertEq(usdc.balanceOf(address(pool)), owed);
    }

    function invariant_redeemedWithinDeposit() public view {
        _assertGhosts();
        bytes32[] memory ids = handler.poolIds();
        for (uint256 i = 0; i < ids.length; i++) {
            PaymentPoolBase.Pool memory p = pool.getPool(ids[i]);
            assertLe(p.totalRedeemed, p.deposit);
        }
    }

    /// @notice Every redeemed unit is one signer's spend and one lane's
    ///         payment.
    function invariant_redeemedEqualsSpentAndLanePaid() public view {
        _assertGhosts();
        bytes32[] memory ids = handler.poolIds();
        address[] memory s = handler.signers();
        address[] memory ops = handler.providers();
        for (uint256 i = 0; i < ids.length; i++) {
            uint256 spent;
            uint256 lanes;
            for (uint256 j = 0; j < s.length; j++) {
                spent += pool.getAuthorization(ids[i], s[j]).spent;
                for (uint256 k = 0; k < ops.length; k++) {
                    lanes += pool.getWatermark(ids[i], s[j], ops[k]).amount;
                }
            }
            uint256 redeemed = pool.getPool(ids[i]).totalRedeemed;
            assertEq(redeemed, spent, "redeemed total differs from signer spend");
            assertEq(redeemed, lanes, "redeemed total differs from lane payments");
        }
    }

    function invariant_spentWithinCap() public view {
        _assertGhosts();
        bytes32[] memory ids = handler.poolIds();
        address[] memory s = handler.signers();
        for (uint256 i = 0; i < ids.length; i++) {
            for (uint256 j = 0; j < s.length; j++) {
                PaymentPoolBase.Authorization memory a = pool.getAuthorization(ids[i], s[j]);
                assertLe(a.spent, a.cap);
            }
        }
    }

    function invariant_capAndExpiryNeverDecrease() public view {
        assertFalse(handler.ghostAuthShrank(), "a cap or expiry decreased");
        _assertGhosts();
    }

    function invariant_laneWatermarkNeverDecreases() public view {
        assertFalse(handler.ghostLaneRegressed(), "a lane watermark decreased");
        _assertGhosts();
    }

    function invariant_laneBytesAdvanceIsPaidShare() public view {
        assertFalse(handler.ghostLaneBytesMismatch(), "a lane's bytes advance is not its paid share");
        _assertGhosts();
    }

    function invariant_onlyAuthorizedClaimsPay() public view {
        assertFalse(handler.ghostWrongKeyPaid(), "a wrong-key voucher moved its lane");
        assertFalse(handler.ghostOverpaid(), "a lane was paid past its voucher");
        _assertGhosts();
    }

    function invariant_payoutExact() public view {
        assertFalse(handler.ghostPayMismatch(), "a voucher paid other than its predicted amount");
        _assertGhosts();
    }

    function invariant_pausedRedeemSucceeds() public view {
        assertFalse(handler.ghostPausedRedeemReverted(), "a redemption reverted while paused");
        _assertGhosts();
    }

    function invariant_statusMovesOnlyForward() public view {
        assertFalse(handler.ghostStatusBadMove(), "a pool status skipped or reversed");
        _assertGhosts();
    }

    function invariant_termsExact() public view {
        assertFalse(handler.ghostTermsMismatch(), "a signer's terms differ from what its capability entitles");
        _assertGhosts();
    }

    function invariant_noPayAfterCloseOrExpiry() public view {
        assertFalse(handler.ghostPaidWhenClosed(), "a closed pool, a pool past its grace window, or expired terms paid");
        _assertGhosts();
    }

    function invariant_badChainNeverPays() public view {
        assertFalse(handler.ghostBadChainPaid(), "a chain that does not walk to its root paid");
        _assertGhosts();
    }

    function invariant_recipientsExact() public view {
        assertFalse(handler.ghostRecipientMismatch(), "a payout reached the wrong account or amount");
        _assertGhosts();
    }

    /// @notice Log how far the campaign reached, for `-vv` runs. A short
    ///         run that misses a path is normal, so nothing is asserted.
    function afterInvariant() public view {
        console2.log("paidRedemptions", handler.paidRedemptions());
        console2.log("multiPoolBatches", handler.multiPoolBatches());
        console2.log("pausedRedeems", handler.pausedRedeems());
        console2.log("sweeps", handler.sweeps());
        console2.log("reclaims", handler.reclaims());
        console2.log("expiredPauseCalls", handler.expiredPauseCalls());
    }
}
