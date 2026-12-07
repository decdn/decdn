// SPDX-License-Identifier: MIT
pragma solidity 0.8.28;

import { Test } from "forge-std/Test.sol";
import { Math } from "@openzeppelin/contracts/utils/math/Math.sol";

import { PaymentPool } from "../src/PaymentPool.sol";
import { PaymentPoolBase } from "../src/PaymentPoolBase.sol";
import { ITokenMessengerV2 } from "../src/interfaces/ICctpV2.sol";
import { MockTokenMessengerV2 } from "./mocks/MockCctp.sol";
import { MintableUSDC } from "./mocks/MintableUSDC.sol";

/// @notice Drives one `PaymentPool` through random sequences of opens,
///         top-ups, issuer changes, signed redemptions, sweeps, closes,
///         reclaims and time. The handler holds every owner, issuer and
///         signer key, so it signs real capabilities and vouchers.
/// @dev    After every action the handler compares each tracked
///         authorization, lane and pool status with the value it saw last,
///         and sets a ghost flag when one moved backward. Each redemption
///         also checks what its own claims may and may not change. A call
///         the handler expects to succeed is made bare, so a revert fails the
///         campaign; a call it expects to fail names the error.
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

    PaymentPool internal pool;
    MintableUSDC internal usdc;

    uint256[] internal _ownerPks;
    uint256[] internal _issuerPks;
    uint256[] internal _signerPks;
    address[] internal _signers;
    address[] internal _providers;
    bytes32[] internal _poolIds;

    /// Set when a lane's bytes advance differs from its paid share, exceeds
    /// the bytes its voucher claims, or happens with no payment.
    bool public ghostLaneBytesMismatch;
    /// Set when a lane is paid more than its voucher asks.
    bool public ghostOverpaid;
    /// Set when a voucher signed by the wrong key moved its lane.
    bool public ghostWrongKeyPaid;
    /// Set when a signer's terms grew without a capability from the owner or
    /// a key that may sign for the pool now.
    bool public ghostUnauthorizedTerms;
    /// Set when an authorization's `cap` or `expiry` decreased.
    bool public ghostAuthShrank;
    /// Set when a lane's `amount` or `bytesDelivered` decreased.
    bool public ghostLaneRegressed;
    /// Set when a pool status moved other than `Open → Closing → Closed`.
    bool public ghostStatusBadMove;

    /// Successful calls per action, to show the campaign reaches each path.
    uint256 public paidRedemptions;
    uint256 public sweeps;
    uint256 public reclaims;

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
        /// The batch carries a capability for `signer` from a key that may
        /// sign for the pool now.
        bool validCap;
        PaymentPoolBase.Lane laneBefore;
        PaymentPoolBase.Authorization authBefore;
    }

    constructor(PaymentPool pool_, MintableUSDC usdc_) {
        pool = pool_;
        usdc = usdc_;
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
        bytes32 poolId = pool.openPool(uint64(deposit));
        vm.stopPrank();
        _poolIds.push(poolId);
    }

    function topUp(uint256 poolSeed, uint256 amount) external checked {
        if (_poolIds.length == 0) return;
        bytes32 poolId = _pickPool(poolSeed);
        amount = bound(amount, 1, 5000e6);
        address funder = address(uint160(0xF00D));
        usdc.mint(funder, amount);
        vm.startPrank(funder);
        usdc.approve(address(pool), amount);
        if (pool.getPool(poolId).status != PaymentPoolBase.Status.Open) {
            vm.expectRevert(PaymentPoolBase.PoolNotOpen.selector);
        }
        pool.topUp(poolId, uint64(amount));
        vm.stopPrank();
    }

    function setIssuer(uint256 poolSeed, uint256 issuerSeed) external checked {
        if (_poolIds.length == 0) return;
        bytes32 poolId = _pickPool(poolSeed);
        vm.prank(pool.getPool(poolId).owner);
        pool.setIssuer(poolId, vm.addr(_issuerPks[issuerSeed % _issuerPks.length]));
    }

    function revokeIssuer(uint256 poolSeed, uint256 issuerSeed) external checked {
        if (_poolIds.length == 0) return;
        bytes32 poolId = _pickPool(poolSeed);
        address issuer = vm.addr(_issuerPks[issuerSeed % _issuerPks.length]);
        address owner = pool.getPool(poolId).owner;
        if (_validUntil(poolId, issuer) != type(uint64).max) vm.expectRevert(PaymentPoolBase.IssuerNotActive.selector);
        vm.prank(owner);
        pool.revokeIssuer(poolId, issuer);
    }

    /// @notice One `redeemMany` call with one pool group from one provider:
    ///         one or two vouchers, one per signer, each with an optional
    ///         capability (none, owner-signed, or signed by an issuer key).
    ///         A voucher is sealed or `PayWord`-chained, sometimes behind the
    ///         watermark, sometimes signed by the wrong key. Two vouchers on a
    ///         small pool contend for its last funds.
    function redeem(uint256 poolSeed, uint256 actorSeed, uint256 capSeed, uint256 voucherSeed) external checked {
        if (_poolIds.length == 0) return;
        address provider = _providers[actorSeed % _providers.length];
        (Redeem[] memory rs, PaymentPoolBase.PoolBatch[] memory batches) =
            _batch(_pickPool(poolSeed), provider, actorSeed, capSeed, voucherSeed);

        vm.prank(provider);
        if (pool.redeemMany(batches) != 0) paidRedemptions++;

        for (uint256 i = 0; i < rs.length; i++) {
            _account(rs[i]);
        }
    }

    /// @dev One pool group of one or two vouchers from distinct signers,
    ///      each with an optional capability.
    function _batch(bytes32 poolId, address provider, uint256 actorSeed, uint256 capSeed, uint256 voucherSeed)
        internal
        view
        returns (Redeem[] memory rs, PaymentPoolBase.PoolBatch[] memory batches)
    {
        uint256 n = _sub(actorSeed, 0) % 3 == 0 ? 2 : 1;
        uint256 first = _sub(actorSeed, 1) % _signerPks.length;
        rs = new Redeem[](n);
        batches = new PaymentPoolBase.PoolBatch[](1);
        batches[0].poolId = poolId;
        batches[0].vouchers = new PaymentPoolBase.LaneVoucher[](n);
        PaymentPoolBase.CapabilityReg[] memory caps = new PaymentPoolBase.CapabilityReg[](n);
        uint256 capCount;
        for (uint256 i = 0; i < n; i++) {
            Redeem memory r = rs[i];
            r.poolId = poolId;
            r.signerPk = _signerPks[(first + i) % _signerPks.length];
            r.signer = vm.addr(r.signerPk);
            r.provider = provider;
            r.laneBefore = pool.getWatermark(poolId, r.signer, provider);
            r.authBefore = pool.getAuthorization(poolId, r.signer);
            (bool sent, PaymentPoolBase.CapabilityReg memory c) = _capability(r, _sub(capSeed, i));
            if (sent) caps[capCount++] = c;
            batches[0].vouchers[i] = _voucher(r, _sub(voucherSeed, i));
        }
        batches[0].capabilities = new PaymentPoolBase.CapabilityReg[](capCount);
        for (uint256 i = 0; i < capCount; i++) {
            batches[0].capabilities[i] = caps[i];
        }
    }

    /// @notice Sweep a non-empty subset of the operators, picked by the bits
    ///         of `mask`.
    function sweep(uint256 mask) external checked {
        mask = bound(mask, 1, 2 ** _providers.length - 1);
        address[] memory ops = new address[](_providers.length);
        uint256 n = 0;
        uint256 total = 0;
        for (uint256 i = 0; i < _providers.length; i++) {
            if ((mask / 2 ** i) % 2 == 1) {
                ops[n++] = _providers[i];
                total += pool.pending(_providers[i]);
            }
        }
        address[] memory batch = new address[](n);
        for (uint256 i = 0; i < n; i++) {
            batch[i] = ops[i];
        }
        if (total == 0) vm.expectRevert(PaymentPoolBase.NothingToSweep.selector);
        else sweeps++;
        pool.sweep(batch);
    }

    function closePool(uint256 poolSeed) external checked {
        if (_poolIds.length == 0) return;
        bytes32 poolId = _pickPool(poolSeed);
        PaymentPoolBase.Pool memory p = pool.getPool(poolId);
        if (p.status != PaymentPoolBase.Status.Open) vm.expectRevert(PaymentPoolBase.PoolNotOpen.selector);
        vm.prank(p.owner);
        pool.closePool(poolId);
    }

    function reclaim(uint256 poolSeed) external checked {
        if (_poolIds.length == 0) return;
        bytes32 poolId = _pickPool(poolSeed);
        PaymentPoolBase.Pool memory p = pool.getPool(poolId);
        // forge-lint: disable-next-line(block-timestamp)
        bool inGrace = block.timestamp < p.disputeDeadline;
        if (p.status != PaymentPoolBase.Status.Closing) {
            vm.expectRevert(PaymentPoolBase.PoolNotClosing.selector);
        } else if (inGrace) {
            vm.expectRevert(PaymentPoolBase.GraceWindowActive.selector);
        } else {
            reclaims++;
        }
        pool.reclaim(poolId);
    }

    /// @notice Advance time: three in four steps are short (1 minute to 3
    ///         days); the rest are long (3 to 40 days), past every 48-hour
    ///         grace and issuer window and often past a capability's expiry
    ///         (up to 30 days).
    function warp(uint256 secs) external checked {
        uint256 step = _sub(secs, 0) % 4 == 0 ? bound(secs, 3 days, 40 days) : bound(secs, 1 minutes, 3 days);
        vm.warp(block.timestamp + step);
    }

    // -----------------------------------------------------------------
    // Signing
    // -----------------------------------------------------------------

    /// @dev At least half the time the newest pool, so redemptions build up on one
    ///      pool; otherwise any pool.
    function _pickPool(uint256 seed) internal view returns (bytes32) {
        if (_sub(seed, 0) % 2 == 0) return _poolIds[_poolIds.length - 1];
        return _poolIds[seed % _poolIds.length];
    }

    function _validUntil(bytes32 poolId, address issuer) internal view returns (uint64) {
        bytes32[] memory ids = new bytes32[](1);
        address[] memory issuers = new address[](1);
        ids[0] = poolId;
        issuers[0] = issuer;
        return pool.getIssuers(ids, issuers)[0];
    }

    /// @dev Zero or one capability for `r.signer`. One in four sends none, so
    ///      the voucher redeems under terms registered earlier. One in two has
    ///      the owner sign it. One in four has an issuer key sign it, which
    ///      registers while the key is an active issuer or a revoked one
    ///      inside its `validUntil`, and is rejected if the owner never made
    ///      it an issuer. One in eight expires before it lands. Records in `r`
    ///      whether the signing key may sign for the pool now.
    function _capability(Redeem memory r, uint256 seed)
        internal
        view
        returns (bool sent, PaymentPoolBase.CapabilityReg memory c)
    {
        uint256 mode = seed % 4;
        if (mode == 0) return (false, c);
        bool byOwner = mode != 3;
        uint256 pk = byOwner ? _ownerPkOf(r.poolId) : _issuerPks[_sub(seed, 1) % _issuerPks.length];
        r.validCap = byOwner || pool.isIssuer(r.poolId, vm.addr(pk));
        uint64 cap = uint64(bound(_sub(seed, 2), 0, 5000e6));
        uint64 expiry = _sub(seed, 3) % 8 == 0
            ? uint64(block.timestamp - 1)
            : uint64(block.timestamp + bound(_sub(seed, 4), 1, 30 days));

        bytes32 structHash = keccak256(abi.encode(CAPABILITY_TYPEHASH, r.signer, cap, r.poolId, expiry));
        (bytes32 sr, bytes32 vs) = _signCompact(pk, structHash);
        return (true, PaymentPoolBase.CapabilityReg(r.signer, cap, expiry, sr, vs));
    }

    /// @dev A voucher on `r`'s lane. One in eight presents a cumulative at or
    ///      below the watermark, one in eight presents bytes at or below it,
    ///      and one in sixteen is signed by the wrong key. Records the claim
    ///      the voucher resolves to in `r`.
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

    /// @dev Check one voucher's effect against what its claim allows:
    ///      - its terms grow only through a capability from a key that may
    ///        sign for the pool now;
    ///      - a wrong-key voucher moves nothing;
    ///      - the lane is paid at most the voucher's ask;
    ///      - the bytes advance is the paid share, `bytesDelta × paid /
    ///        desired` against the pre-call watermark, never more than the
    ///        bytes claimed, and zero without a payment.
    function _account(Redeem memory r) internal {
        PaymentPoolBase.Authorization memory a = pool.getAuthorization(r.poolId, r.signer);
        if (!r.validCap && (a.cap != r.authBefore.cap || a.expiry != r.authBefore.expiry)) {
            ghostUnauthorizedTerms = true;
        }

        PaymentPoolBase.Lane memory before = r.laneBefore;
        PaymentPoolBase.Lane memory after_ = pool.getWatermark(r.poolId, r.signer, r.provider);
        if (after_.amount < before.amount || after_.bytesDelivered < before.bytesDelivered) return;
        uint256 bytesAdvance = after_.bytesDelivered - before.bytesDelivered;
        if (after_.amount == before.amount) {
            if (bytesAdvance != 0) ghostLaneBytesMismatch = true;
            return;
        }
        if (r.wrongKey) ghostWrongKeyPaid = true;
        if (after_.amount > r.claimed) {
            ghostOverpaid = true;
            return;
        }
        uint256 paid = after_.amount - before.amount;
        uint256 desired = r.claimed - before.amount;
        uint256 bytesDelta = r.claimedBytes > before.bytesDelivered ? r.claimedBytes - before.bytesDelivered : 0;
        if (bytesAdvance > bytesDelta || bytesAdvance != Math.mulDiv(bytesDelta, paid, desired)) {
            ghostLaneBytesMismatch = true;
        }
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
///         than its cap; only the owner or a valid issuer sets terms, and only
///         the signer's own key moves a lane, never past its claim; capability
///         terms, lane watermarks and pool status only move forward; and a
///         lane's bytes advance only by the share its payment covers.
/// forge-config: default.invariant.fail-on-revert = true
contract PaymentPoolInvariantTest is Test {
    uint32 internal constant SRC_DOMAIN = 3;
    uint32 internal constant SWEEP_DOMAIN = 0;
    uint32 internal constant DISPUTE_WINDOW = 48 hours;
    uint256 internal constant OPERATOR_BPS = 6000;

    MintableUSDC internal usdc;
    PaymentPool internal pool;
    PaymentPoolHandler internal handler;

    function setUp() public {
        vm.warp(1_800_000_000);
        usdc = new MintableUSDC();
        MockTokenMessengerV2 messenger = new MockTokenMessengerV2(SRC_DOMAIN);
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
        handler = new PaymentPoolHandler(pool, usdc);
        targetContract(address(handler));
    }

    function invariant_balanceEqualsLiveDepositsAndPending() public view {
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
        bytes32[] memory ids = handler.poolIds();
        for (uint256 i = 0; i < ids.length; i++) {
            PaymentPoolBase.Pool memory p = pool.getPool(ids[i]);
            assertLe(p.totalRedeemed, p.deposit);
        }
    }

    /// @notice Every redeemed unit is one signer's spend and one lane's
    ///         payment.
    function invariant_redeemedEqualsSpentAndLanePaid() public view {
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
    }

    function invariant_laneWatermarkNeverDecreases() public view {
        assertFalse(handler.ghostLaneRegressed(), "a lane watermark decreased");
    }

    function invariant_laneBytesAdvanceIsPaidShare() public view {
        assertFalse(handler.ghostLaneBytesMismatch(), "a lane's bytes advance is not its paid share");
    }

    function invariant_onlyAuthorizedClaimsPay() public view {
        assertFalse(handler.ghostUnauthorizedTerms(), "terms grew without a valid capability");
        assertFalse(handler.ghostWrongKeyPaid(), "a wrong-key voucher moved its lane");
        assertFalse(handler.ghostOverpaid(), "a lane was paid past its voucher");
    }

    function invariant_statusMovesOnlyForward() public view {
        assertFalse(handler.ghostStatusBadMove(), "a pool status skipped or reversed");
    }
}
