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
///         and sets a ghost flag when one moved backward.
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

    /// Set when a lane's bytes advance differs from the paid-proportional
    /// share the handler computed.
    bool public ghostLaneBytesMismatch;
    /// Set when an authorization's `cap` or `expiry` decreased.
    bool public ghostAuthShrank;
    /// Set when a lane's `amount` or `bytesDelivered` decreased.
    bool public ghostLaneRegressed;
    /// Set when a pool status moved other than `Open → Closing → Closed`.
    bool public ghostStatusBadMove;

    mapping(bytes32 poolId => mapping(address signer => PaymentPoolBase.Authorization)) internal _lastAuth;
    mapping(bytes32 poolId => mapping(address signer => mapping(address provider => PaymentPoolBase.Lane))) internal
        _lastLane;
    mapping(bytes32 poolId => PaymentPoolBase.Status) internal _lastStatus;

    /// @dev One redemption's inputs and the claim its voucher resolves to.
    struct Redeem {
        bytes32 poolId;
        address signer;
        uint256 signerPk;
        address provider;
        uint64 claimed;
        uint64 claimedBytes;
    }

    constructor(PaymentPool pool_, MintableUSDC usdc_) {
        pool = pool_;
        usdc = usdc_;
        for (uint256 i = 0; i < 3; i++) {
            _ownerPks.push(0xA100 + i);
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
        bytes32 poolId = _poolIds[poolSeed % _poolIds.length];
        amount = bound(amount, 1, 5000e6);
        address funder = address(uint160(0xF00D));
        usdc.mint(funder, amount);
        vm.startPrank(funder);
        usdc.approve(address(pool), amount);
        try pool.topUp(poolId, uint64(amount)) { } catch { }
        vm.stopPrank();
    }

    function setIssuer(uint256 poolSeed, uint256 issuerSeed) external checked {
        if (_poolIds.length == 0) return;
        bytes32 poolId = _poolIds[poolSeed % _poolIds.length];
        vm.prank(pool.getPool(poolId).owner);
        pool.setIssuer(poolId, vm.addr(_issuerPks[issuerSeed % _issuerPks.length]));
    }

    function revokeIssuer(uint256 poolSeed, uint256 issuerSeed) external checked {
        if (_poolIds.length == 0) return;
        bytes32 poolId = _poolIds[poolSeed % _poolIds.length];
        vm.prank(pool.getPool(poolId).owner);
        try pool.revokeIssuer(poolId, vm.addr(_issuerPks[issuerSeed % _issuerPks.length])) { } catch { }
    }

    /// @notice One `redeemMany` call with one pool group: an optional
    ///         capability (signed by the owner, an issuer key, or neither) and
    ///         one voucher (sealed or `PayWord`-chained, sometimes behind the
    ///         watermark, sometimes signed by the wrong key).
    function redeem(
        uint256 poolSeed,
        uint256 actorSeed,
        uint256 capSeed,
        uint256 amountSeed,
        uint256 bytesSeed,
        uint256 chainSeed
    ) external checked {
        if (_poolIds.length == 0) return;
        Redeem memory r;
        r.poolId = _poolIds[poolSeed % _poolIds.length];
        r.signerPk = _signerPks[actorSeed % _signerPks.length];
        r.signer = vm.addr(r.signerPk);
        r.provider = _providers[(actorSeed / _signerPks.length) % _providers.length];

        PaymentPoolBase.PoolBatch[] memory batches = new PaymentPoolBase.PoolBatch[](1);
        batches[0].poolId = r.poolId;
        batches[0].capabilities = _capability(r, capSeed);
        batches[0].vouchers = new PaymentPoolBase.LaneVoucher[](1);
        PaymentPoolBase.Lane memory before = pool.getWatermark(r.poolId, r.signer, r.provider);
        batches[0].vouchers[0] = _voucher(r, before, amountSeed, bytesSeed, chainSeed);

        vm.prank(r.provider);
        pool.redeemMany(batches);

        _account(r, before, pool.getWatermark(r.poolId, r.signer, r.provider));
    }

    /// @notice Sweep a non-empty subset of the operators, picked by the bits
    ///         of `mask`.
    function sweep(uint256 mask) external checked {
        mask = bound(mask, 1, 2 ** _providers.length - 1);
        address[] memory ops = new address[](_providers.length);
        uint256 n = 0;
        for (uint256 i = 0; i < _providers.length; i++) {
            if ((mask / 2 ** i) % 2 == 1) ops[n++] = _providers[i];
        }
        address[] memory batch = new address[](n);
        for (uint256 i = 0; i < n; i++) {
            batch[i] = ops[i];
        }
        try pool.sweep(batch) { } catch { }
    }

    function closePool(uint256 poolSeed) external checked {
        if (_poolIds.length == 0) return;
        bytes32 poolId = _poolIds[poolSeed % _poolIds.length];
        vm.prank(pool.getPool(poolId).owner);
        try pool.closePool(poolId) { } catch { }
    }

    function reclaim(uint256 poolSeed) external checked {
        if (_poolIds.length == 0) return;
        try pool.reclaim(_poolIds[poolSeed % _poolIds.length]) { } catch { }
    }

    function warp(uint256 secs) external checked {
        vm.warp(block.timestamp + bound(secs, 1 minutes, 3 days));
    }

    // -----------------------------------------------------------------
    // Signing
    // -----------------------------------------------------------------

    /// @dev Zero or one capability for `r.signer`. Seed mode 0 sends none,
    ///      mode 1 has the owner sign it, and modes 2-3 have an issuer key
    ///      sign it, which registers only while the owner keeps that key an
    ///      issuer. One in eight expires before it lands.
    function _capability(Redeem memory r, uint256 seed)
        internal
        view
        returns (PaymentPoolBase.CapabilityReg[] memory caps)
    {
        uint256 mode = seed % 4;
        if (mode == 0) return new PaymentPoolBase.CapabilityReg[](0);
        uint256 pk = mode == 1 ? _ownerPkOf(r.poolId) : _issuerPks[_sub(seed, 1) % _issuerPks.length];
        uint64 cap = uint64(bound(_sub(seed, 2), 0, 5000e6));
        uint64 expiry = _sub(seed, 3) % 8 == 0
            ? uint64(block.timestamp - 1)
            : uint64(block.timestamp + bound(_sub(seed, 4), 1, 30 days));

        bytes32 structHash = keccak256(abi.encode(CAPABILITY_TYPEHASH, r.signer, cap, r.poolId, expiry));
        (bytes32 sr, bytes32 vs) = _signCompact(pk, structHash);
        caps = new PaymentPoolBase.CapabilityReg[](1);
        caps[0] = PaymentPoolBase.CapabilityReg(r.signer, cap, expiry, sr, vs);
    }

    /// @dev A voucher on `r`'s lane. One in eight presents a cumulative at or
    ///      below the watermark, one in eight presents bytes at or below it,
    ///      and one in sixteen is signed by the wrong key. Records the claim
    ///      the voucher resolves to in `r`.
    function _voucher(
        Redeem memory r,
        PaymentPoolBase.Lane memory w,
        uint256 amountSeed,
        uint256 bytesSeed,
        uint256 chainSeed
    ) internal view returns (PaymentPoolBase.LaneVoucher memory v) {
        v.signer = r.signer;
        v.cumulative = amountSeed % 8 == 0
            ? uint64(bound(amountSeed, 0, w.amount))
            : w.amount + uint64(bound(amountSeed, 1, 2000e6));
        v.bytesDelivered = bytesSeed % 8 == 0
            ? uint64(bound(bytesSeed, 0, w.bytesDelivered))
            : w.bytesDelivered + uint64(bound(bytesSeed, 0, 1e12));

        uint256 chainIndex = bound(chainSeed, 0, 3);
        uint64 chunkPrice;
        if (chainIndex != 0) {
            chunkPrice = uint64(bound(_sub(chainSeed, 1), 0, 5e6));
            v.preimage = keccak256(abi.encode(chainSeed));
            bytes32 walked = v.preimage;
            for (uint256 i = 0; i < chainIndex; i++) {
                walked = keccak256(abi.encodePacked(walked));
            }
            v.chainRoot = walked;
            v.chainMeter = (uint256(chunkPrice) << 8) | chainIndex;
        }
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
        uint256 pk = _sub(chainSeed, 2) % 16 == 0 ? r.signerPk + 1 : r.signerPk;
        (v.r, v.vs) = _signCompact(pk, structHash);
    }

    /// @dev An independent sub-seed: the fuzzer favors small and edge
    ///      values, so shifting one seed would leave every derived field zero.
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
        return _ownerPks[0];
    }

    // -----------------------------------------------------------------
    // Ghost bookkeeping
    // -----------------------------------------------------------------

    /// @dev Flag a lane whose bytes advanced by anything other than its
    ///      paid share, `bytesDelta × paid / desired` against the pre-call
    ///      watermark.
    function _account(Redeem memory r, PaymentPoolBase.Lane memory before, PaymentPoolBase.Lane memory after_)
        internal
    {
        if (after_.amount <= before.amount) return;
        uint256 paid = after_.amount - before.amount;
        uint256 desired = r.claimed - before.amount;
        uint256 bytesDelta = r.claimedBytes > before.bytesDelivered ? r.claimedBytes - before.bytesDelivered : 0;
        uint256 bytesPaid = Math.mulDiv(bytesDelta, paid, desired);
        if (after_.bytesDelivered < before.bytesDelivered || after_.bytesDelivered - before.bytesDelivered != bytesPaid)
        {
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
/// @notice The pool holds at least every live pool's unspent deposit plus
///         every operator's unswept share; no pool pays out more than its
///         deposit and no signer more than its cap; capability terms, lane
///         watermarks and pool status only move forward; and a lane's
///         bytes advance only by the share its payment covers.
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

    function invariant_balanceCoversLiveDepositsAndPending() public view {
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
        assertGe(usdc.balanceOf(address(pool)), owed);
    }

    function invariant_redeemedWithinDeposit() public view {
        bytes32[] memory ids = handler.poolIds();
        for (uint256 i = 0; i < ids.length; i++) {
            PaymentPoolBase.Pool memory p = pool.getPool(ids[i]);
            assertLe(p.totalRedeemed, p.deposit);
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

    function invariant_statusMovesOnlyForward() public view {
        assertFalse(handler.ghostStatusBadMove(), "a pool status skipped or reversed");
    }
}
