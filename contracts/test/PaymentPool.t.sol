// SPDX-License-Identifier: MIT
pragma solidity 0.8.28;

import { Test } from "forge-std/Test.sol";
import { Vm, VmSafe } from "forge-std/Vm.sol";
import { ERC20 } from "@openzeppelin/contracts/token/ERC20/ERC20.sol";
import { IERC20 } from "@openzeppelin/contracts/token/ERC20/IERC20.sol";
import { ECDSA } from "@openzeppelin/contracts/utils/cryptography/ECDSA.sol";

import { PaymentPool } from "../src/PaymentPool.sol";
import { PaymentPoolBase } from "../src/PaymentPoolBase.sol";
import { ITokenMessengerV2 } from "../src/interfaces/ICctpV2.sol";
import { MockTokenMessengerV2 } from "./mocks/MockCctp.sol";

contract MockUSDC is ERC20 {
    constructor() ERC20("USDC", "USDC") {
        _mint(msg.sender, 1_000_000_000e6);
    }

    function decimals() public pure override returns (uint8) {
        return 6;
    }
}

/// @notice Minimal ERC-1271 smart-account wallet that honours signatures from
///         its owner key.
contract MockERC1271Wallet {
    bytes4 internal constant MAGIC = 0x1626ba7e;
    address public immutable owner;

    constructor(address owner_) {
        owner = owner_;
    }

    function isValidSignature(bytes32 hash, bytes calldata signature) external view returns (bytes4) {
        (address recovered, ECDSA.RecoverError err,) = ECDSA.tryRecover(hash, signature);
        return (err == ECDSA.RecoverError.NoError && recovered == owner) ? MAGIC : bytes4(0xffffffff);
    }
}

/// @dev Code an EOA owner could attach to its address (e.g. an EIP-7702
///      delegate) that refuses every ERC-1271 check.
contract RejectingWallet {
    function isValidSignature(bytes32, bytes calldata) external pure returns (bytes4) {
        return 0xffffffff;
    }
}

/// @dev A `CapabilityReg` from a 65-byte `r ‖ s ‖ v` signature, folded into the
///      EIP-2098 compact pair the contract takes. Any other length becomes a
///      zero pair, which recovers nothing. A free function, so its named
///      parameters name the packed fields without shadowing test state.
function _reg(uint64 spendingCap, uint64 expiry, bytes memory ownerSig)
    pure
    returns (PaymentPoolBase.CapabilityReg memory)
{
    (bytes32 r, bytes32 vs) = _compact(ownerSig);
    return PaymentPoolBase.CapabilityReg({ terms: (uint256(spendingCap) << 64) | expiry, r: r, vs: vs });
}

/// @dev The EIP-2098 compact pair of a 65-byte `r ‖ s ‖ v` signature with
///      `v` of 27 or 28, or a zero pair for any other input (another length or
///      another `v`).
function _compact(bytes memory sig) pure returns (bytes32 r, bytes32 vs) {
    if (sig.length != 65) return (bytes32(0), bytes32(0));
    bytes32 s;
    uint8 v;
    // solhint-disable-next-line no-inline-assembly
    assembly ("memory-safe") {
        r := mload(add(sig, 0x20))
        s := mload(add(sig, 0x40))
        v := byte(0, mload(add(sig, 0x60)))
    }
    if (v != 27 && v != 28) return (bytes32(0), bytes32(0));
    vs = bytes32(uint256(s) | (uint256(v - 27) << 255));
}

contract PaymentPoolTest is Test {
    MockUSDC internal usdc;
    MockTokenMessengerV2 internal messenger;
    PaymentPool internal pool;

    uint256 internal constant OWNER_PK = 0xC11E27;
    uint256 internal constant SIGNER_PK = 0x519E7;
    uint256 internal constant STRANGER_PK = 0xBADBAD;
    address internal owner; // vm.addr(OWNER_PK)
    address internal signer; // vm.addr(SIGNER_PK)
    address internal provider = address(0xB0B);
    address internal pauser = address(0xDEAD);
    address internal stranger = address(0x5747A);
    address internal sweepRecipient = address(0x5EE9);

    /// CCTP domains of the payment chain and the governance chain.
    uint32 internal constant SRC_DOMAIN = 3;
    uint32 internal constant SWEEP_DOMAIN = 0;
    uint32 internal constant DISPUTE_WINDOW = 48 hours;
    /// Share of each redemption paid to the redeemer in the same transaction.
    uint256 internal constant OPERATOR_BPS = 6000;
    /// The dormant `minDeposit`: any non-zero deposit opens. Tests that
    /// exercise an armed floor construct a pool with `ARMED_MIN`.
    uint64 internal constant MIN_DEPOSIT = 0;
    uint64 internal constant ARMED_MIN = 5e6;
    uint256 internal constant MIN_SWEEP = 25e6;
    uint64 internal constant DEPOSIT = 1000e6;
    uint64 internal constant SPENDING_CAP = 500e6;
    uint64 internal expiry; // far-future capability expiry, set in setUp
    /// Lanes in the smaller of the two calls each `test_redeemMany_gas_*`
    /// benchmark subtracts; the larger has twice as many.
    uint256 internal constant REDEEM_MANY_GAS_BENCHMARK_N = 10;

    bytes32 internal constant CAPABILITY_TYPEHASH =
        keccak256("Capability(address signer,uint256 spendingCap,bytes32 poolId,uint64 expiry)");
    bytes32 internal constant VOUCHER_TYPEHASH =
        keccak256("Voucher(bytes32 poolId,address provider,uint256 amount,bytes32 chainRoot,uint256 chunkPrice)");
    /// @dev Mirrors the ADR 003 `MAX_CHAIN_LENGTH`: the highest chain index,
    ///      which is the `uint8` domain's own ceiling.
    uint8 internal constant MAX_CHAIN_LENGTH = 255;
    bytes32 internal constant TRANSFER_SIG = keccak256("Transfer(address,address,uint256)");

    /// @dev Mirrors `PaymentPoolBase.PoolRedeemed` for `vm.expectEmit`.
    event PoolRedeemed(bytes32 indexed poolId, address indexed provider, uint256[] lanes);

    /// @dev One `PoolRedeemed` entry: the signer above the low 96 bits, which
    ///      hold the lane's paid cumulative.
    function _entry(address signer_, uint64 paidCumulative) internal pure returns (uint256) {
        return (uint256(uint160(signer_)) << 96) | paidCumulative;
    }

    /// @dev A one-lane `PoolRedeemed` payload.
    function _settled(address signer_, uint64 paidCumulative) internal pure returns (uint256[] memory lanes) {
        lanes = new uint256[](1);
        lanes[0] = _entry(signer_, paidCumulative);
    }

    /// @dev `signer_`'s registered terms and spend.
    function _authorized(bytes32 poolId, address signer_) internal view returns (uint64, uint64, uint64) {
        PaymentPoolBase.Authorization memory a = pool.getAuthorization(poolId, signer_);
        return (a.cap, a.expiry, a.spent);
    }

    /// @dev Mirrors `PaymentPoolBase.ClaimsRejected` for `vm.expectEmit`.
    event ClaimsRejected(address indexed provider, PaymentPoolBase.Rejected[] items);

    /// @dev Expect the next call to `emitter` to emit one `ClaimsRejected` for
    ///      `payee` carrying the single item `(poolId, index, reason)`.
    function _expectRejected(
        address emitter,
        address payee,
        bytes32 poolId,
        uint256 index,
        PaymentPoolBase.RejectReason reason
    ) internal {
        PaymentPoolBase.Rejected[] memory items = new PaymentPoolBase.Rejected[](1);
        items[0] = PaymentPoolBase.Rejected({ poolId: poolId, index: index, reason: reason });
        vm.expectEmit(true, true, true, true, emitter);
        emit ClaimsRejected(payee, items);
    }

    /// @dev Mirrors for `vm.expectEmit`: close and reclaim.
    event PoolCloseInitiated(bytes32 indexed poolId, address indexed owner, uint256 disputeDeadline);
    event PoolReclaimed(bytes32 indexed poolId, address indexed owner, uint256 ownerRefund);

    function setUp() public {
        owner = vm.addr(OWNER_PK);
        signer = vm.addr(SIGNER_PK);

        usdc = new MockUSDC();
        messenger = new MockTokenMessengerV2(SRC_DOMAIN);
        messenger.setRemote(SWEEP_DOMAIN, address(0x7E3));
        expiry = uint64(block.timestamp + 365 days);

        pool = _deployPool(usdc, MIN_DEPOSIT);

        usdc.transfer(owner, 100_000e6);
        vm.prank(owner);
        usdc.approve(address(pool), type(uint256).max);
    }

    // -----------------------------------------------------------------
    // Helpers
    // -----------------------------------------------------------------

    /// @dev A pool on `token` with the fixture's parameters and `minDeposit_`.
    function _deployPool(IERC20 token, uint64 minDeposit_) internal returns (PaymentPool) {
        return new PaymentPool({
            usdc_: token,
            tokenMessenger_: ITokenMessengerV2(address(messenger)),
            sweepRecipient_: sweepRecipient,
            sweepDomain_: SWEEP_DOMAIN,
            disputeWindow_: DISPUTE_WINDOW,
            operatorBps_: OPERATOR_BPS,
            minDeposit_: minDeposit_,
            minSweep_: MIN_SWEEP,
            pauser_: pauser
        });
    }

    function _open() internal returns (bytes32 poolId) {
        vm.prank(owner);
        poolId = pool.openPool(DEPOSIT);
    }

    /// @dev The same-transaction operator share of a call that paid `paid`.
    function _share(uint256 paid) internal pure returns (uint256) {
        return paid * OPERATOR_BPS / 10_000;
    }

    /// @dev Everything redemptions to `payee` drew: the operator share it holds
    ///      plus the fee total. The fixture payees start with no USDC, so with
    ///      one payee this is the total the pool paid out.
    function _settledTo(address payee) internal view returns (uint256) {
        return usdc.balanceOf(payee) + pool.unsweptFees();
    }

    /// @dev The number of USDC `Transfer` logs out of `from` in `logs`.
    function _transfersFrom(Vm.Log[] memory logs, address from) internal view returns (uint256 n) {
        for (uint256 i = 0; i < logs.length; i++) {
            if (
                logs[i].emitter == address(usdc) && logs[i].topics.length == 3 && logs[i].topics[0] == TRANSFER_SIG
                    && logs[i].topics[1] == bytes32(uint256(uint160(from)))
            ) n++;
        }
    }

    // -----------------------------------------------------------------
    // openPool
    // -----------------------------------------------------------------

    function test_openPool_derivesIdFromOwnerNonceAndIncrements() public {
        bytes32 expected0 = keccak256(abi.encodePacked(owner, uint256(0)));
        bytes32 id0 = _open();
        assertEq(id0, expected0);
        assertEq(pool.ownerPoolNonce(owner), 1);

        bytes32 expected1 = keccak256(abi.encodePacked(owner, uint256(1)));
        bytes32 id1 = _open();
        assertEq(id1, expected1);
        assertEq(pool.ownerPoolNonce(owner), 2);
        assertTrue(id0 != id1);
    }

    function test_openPool_namesNoProvider() public {
        // No provider is ever named at `openPool`: the pool records only its
        // owner and opens `Open`.
        bytes32 id = _open();
        PaymentPoolBase.Pool memory p = pool.getPool(id);
        assertEq(p.owner, owner);
        assertEq(uint256(p.status), uint256(PaymentPoolBase.Status.Open));
    }

    function test_openPool_revertsOnZeroDeposit() public {
        vm.prank(owner);
        vm.expectRevert(PaymentPoolBase.ZeroAmount.selector);
        pool.openPool(0);
    }

    function test_openPool_acceptsOneBaseUnit() public {
        // `minDeposit == 0` (the dormant launch value) preserves the
        // any-non-zero-deposit-opens behavior.
        vm.prank(owner);
        bytes32 id = pool.openPool(1);
        assertEq(pool.getPool(id).deposit, 1, "a one-base-unit deposit must open");
    }

    function test_openPool_enforcesArmedMinDeposit() public {
        pool = _deployPool(usdc, ARMED_MIN);
        vm.prank(owner);
        usdc.approve(address(pool), type(uint256).max);

        vm.prank(owner);
        vm.expectRevert(
            abi.encodeWithSelector(PaymentPoolBase.BelowMinDeposit.selector, uint256(ARMED_MIN - 1), uint256(ARMED_MIN))
        );
        pool.openPool(ARMED_MIN - 1);

        // Exactly the minimum opens; above it too.
        vm.prank(owner);
        bytes32 id = pool.openPool(ARMED_MIN);
        assertEq(pool.getPool(id).deposit, ARMED_MIN, "exactly minDeposit must open");
        vm.prank(owner);
        pool.openPool(ARMED_MIN + 1);
    }

    function test_openPool_creditsReceivedDeltaNotRequested() public {
        FeeOnTransferUSDC feeUsdc = new FeeOnTransferUSDC();
        PaymentPool feePool = _deployPool(feeUsdc, MIN_DEPOSIT);
        feeUsdc.transfer(owner, 100_000e6);
        vm.prank(owner);
        feeUsdc.approve(address(feePool), type(uint256).max);
        feeUsdc.setFeeBps(100);

        uint256 expected = DEPOSIT - (DEPOSIT * 100 / 10_000);
        vm.prank(owner);
        bytes32 id = feePool.openPool(DEPOSIT);

        assertEq(feePool.getPool(id).deposit, expected, "credited the delta");
        assertLt(feePool.getPool(id).deposit, DEPOSIT, "and it is less than requested");
        assertEq(feeUsdc.balanceOf(address(feePool)), expected, "which matches the real balance");
    }

    function test_openPool_revertsWhenTokenConfiscatesWholeDeposit() public {
        FeeOnTransferUSDC feeUsdc = new FeeOnTransferUSDC();
        PaymentPool feePool = _deployPool(feeUsdc, MIN_DEPOSIT);
        feeUsdc.transfer(owner, 100_000e6);
        vm.prank(owner);
        feeUsdc.approve(address(feePool), type(uint256).max);
        feeUsdc.setFeeBps(10_000); // 100% burn

        vm.prank(owner);
        vm.expectRevert(PaymentPoolBase.ZeroAmount.selector);
        feePool.openPool(DEPOSIT);
    }

    function test_openPool_minDepositEnforcedOnReceivedNotRequested() public {
        FeeOnTransferUSDC feeUsdc = new FeeOnTransferUSDC();
        PaymentPool feePool = _deployPool(feeUsdc, ARMED_MIN);
        feeUsdc.transfer(owner, 100_000e6);
        vm.prank(owner);
        feeUsdc.approve(address(feePool), type(uint256).max);
        feeUsdc.setFeeBps(100);

        // The requested deposit meets the minimum, but the credited delta
        // falls below it once the transfer fee shaves it — the floor reads
        // `received`, so the open reverts.
        uint256 received = ARMED_MIN - (uint256(ARMED_MIN) * 100 / 10_000);
        vm.prank(owner);
        vm.expectRevert(abi.encodeWithSelector(PaymentPoolBase.BelowMinDeposit.selector, received, uint256(ARMED_MIN)));
        feePool.openPool(ARMED_MIN);
    }

    // -----------------------------------------------------------------
    // topUp
    // -----------------------------------------------------------------

    function test_topUp_increasesDeposit() public {
        bytes32 id = _open();
        vm.prank(owner);
        pool.topUp(id, 500e6);
        assertEq(pool.getPool(id).deposit, DEPOSIT + 500e6);
    }

    /// Any caller can top up an open pool. The money stays the owner's: the
    /// unspent rest refunds to the owner on `reclaim`.
    function test_topUp_openToAnyCaller() public {
        bytes32 id = _open();
        usdc.transfer(stranger, 500e6);
        vm.prank(stranger);
        usdc.approve(address(pool), type(uint256).max);
        vm.prank(stranger);
        pool.topUp(id, 500e6);
        assertEq(pool.getPool(id).deposit, DEPOSIT + 500e6);

        vm.prank(owner);
        pool.closePool(id);
        vm.warp(block.timestamp + DISPUTE_WINDOW);
        uint256 before = usdc.balanceOf(owner);
        pool.reclaim(id);
        assertEq(usdc.balanceOf(owner) - before, DEPOSIT + 500e6, "refund goes to the owner");
        assertEq(usdc.balanceOf(stranger), 0);
    }

    function test_topUp_revertsOnUnknownPool() public {
        vm.prank(owner);
        vm.expectRevert(PaymentPoolBase.PoolNotOpen.selector);
        pool.topUp(keccak256("no such pool"), 1);
    }

    function test_topUp_revertsWhenClosing() public {
        bytes32 id = _open();
        vm.prank(owner);
        pool.closePool(id);

        vm.prank(owner);
        vm.expectRevert(PaymentPoolBase.PoolNotOpen.selector);
        pool.topUp(id, 1);
    }

    /// @dev `PaymentPoolHarness` (below) forces a pool straight to `Closed`.
    function _harness() internal returns (PaymentPoolHarness harness) {
        harness = new PaymentPoolHarness({
            usdc_: usdc,
            tokenMessenger_: ITokenMessengerV2(address(messenger)),
            sweepRecipient_: sweepRecipient,
            sweepDomain_: SWEEP_DOMAIN,
            disputeWindow_: DISPUTE_WINDOW,
            operatorBps_: OPERATOR_BPS,
            minDeposit_: MIN_DEPOSIT,
            minSweep_: MIN_SWEEP,
            pauser_: pauser
        });
        vm.prank(owner);
        usdc.approve(address(harness), type(uint256).max);
    }

    function test_topUp_creditsReceivedDelta() public {
        FeeOnTransferUSDC feeUsdc = new FeeOnTransferUSDC();
        PaymentPool feePool = _deployPool(feeUsdc, MIN_DEPOSIT);
        feeUsdc.transfer(owner, 100_000e6);
        vm.prank(owner);
        feeUsdc.approve(address(feePool), type(uint256).max);

        vm.prank(owner);
        bytes32 id = feePool.openPool(DEPOSIT);
        assertEq(feePool.getPool(id).deposit, DEPOSIT, "opened at full value (fee not yet armed)");

        feeUsdc.setFeeBps(100);
        uint64 top = 500e6;
        uint64 credited = top - (top * 100 / 10_000);
        vm.prank(owner);
        feePool.topUp(id, top);

        assertEq(feePool.getPool(id).deposit, DEPOSIT + credited, "top-up credits its delta");
        assertEq(feeUsdc.balanceOf(address(feePool)), DEPOSIT + credited, "and it matches the real balance");
    }

    function test_topUp_unaffectedByMinDeposit() public {
        // The Sybil floor prices minting a NEW pool identity; adding to an
        // existing pool stays free of it, down to a single base unit.
        pool = _deployPool(usdc, ARMED_MIN);
        vm.prank(owner);
        usdc.approve(address(pool), type(uint256).max);
        vm.prank(owner);
        bytes32 id = pool.openPool(ARMED_MIN);

        vm.prank(owner);
        pool.topUp(id, 1);
        assertEq(pool.getPool(id).deposit, ARMED_MIN + 1, "a sub-minimum top-up must credit");
    }

    // -----------------------------------------------------------------
    // Constructor validation
    // -----------------------------------------------------------------

    function test_constructor_revertsOnZeroUsdc() public {
        vm.expectRevert(PaymentPoolBase.ZeroAddress.selector);
        _deployPool(IERC20(address(0)), MIN_DEPOSIT);
    }

    function test_constructor_storesImmutables() public view {
        assertEq(address(pool.usdc()), address(usdc));
        assertEq(address(pool.tokenMessenger()), address(messenger));
        assertEq(pool.sweepRecipient(), sweepRecipient);
        assertEq(pool.sweepDomain(), SWEEP_DOMAIN);
        assertEq(pool.disputeWindow(), DISPUTE_WINDOW);
        assertEq(pool.operatorBps(), OPERATOR_BPS);
        assertEq(pool.minDeposit(), MIN_DEPOSIT);
        assertEq(pool.MIN_SWEEP(), MIN_SWEEP);
        assertEq(pool.pauser(), pauser);
    }

    // -----------------------------------------------------------------
    // EIP-712 typing
    // -----------------------------------------------------------------

    function test_eip712_typehashesMatchAdr003() public view {
        assertEq(pool.CAPABILITY_TYPEHASH(), CAPABILITY_TYPEHASH);
        assertEq(pool.VOUCHER_TYPEHASH(), VOUCHER_TYPEHASH);

        bytes32 expectedDomainSeparator = keccak256(
            abi.encode(
                keccak256("EIP712Domain(string name,string version,uint256 chainId,address verifyingContract)"),
                keccak256(bytes("PaymentPool")),
                keccak256(bytes("1")),
                block.chainid,
                address(pool)
            )
        );
        assertEq(pool.DOMAIN_SEPARATOR(), expectedDomainSeparator);
    }

    // -----------------------------------------------------------------
    // redeem — signing helpers
    // -----------------------------------------------------------------

    function _digestFor(address verifyingContract, bytes32 structHash) internal view returns (bytes32) {
        bytes32 domainSeparator = keccak256(
            abi.encode(
                keccak256("EIP712Domain(string name,string version,uint256 chainId,address verifyingContract)"),
                keccak256(bytes("PaymentPool")),
                keccak256(bytes("1")),
                block.chainid,
                verifyingContract
            )
        );
        return keccak256(abi.encodePacked("\x19\x01", domainSeparator, structHash));
    }

    function _signCapabilityFor(
        address verifyingContract,
        bytes32 poolId,
        address signer_,
        uint64 spendingCap,
        uint64 exp,
        uint256 pk
    ) internal view returns (bytes memory) {
        bytes32 structHash = keccak256(abi.encode(CAPABILITY_TYPEHASH, signer_, spendingCap, poolId, exp));
        (uint8 v, bytes32 r, bytes32 s) = vm.sign(pk, _digestFor(verifyingContract, structHash));
        return abi.encodePacked(r, s, v);
    }

    /// @dev A voucher signature in the EIP-2098 compact form the contract
    ///      takes: `vs` is `s` with the recovery bit folded into its top bit.
    ///      `vm.sign` always yields a low-`s` signature, which is what makes
    ///      that bit free.
    struct Sig {
        bytes32 r;
        bytes32 vs;
    }

    function _signVoucherFor(address verifyingContract, bytes32 poolId, address provider_, uint64 amount, uint256 pk)
        internal
        view
        returns (Sig memory)
    {
        return _signVoucherChained(verifyingContract, poolId, provider_, amount, bytes32(0), 0, pk);
    }

    /// @dev The full voucher signature, including the two `PayWord` fields.
    ///      `_signVoucherFor` is the sealed case of this (a zero root at a zero
    ///      price), which every non-chain test in this file uses.
    function _signVoucherChained(
        address verifyingContract,
        bytes32 poolId,
        address provider_,
        uint64 amount,
        bytes32 chainRoot,
        uint64 chunkPrice,
        uint256 pk
    ) internal view returns (Sig memory) {
        bytes32 structHash = keccak256(
            abi.encode(VOUCHER_TYPEHASH, poolId, provider_, amount, chainRoot, uint256(chunkPrice))
        );
        (uint8 v, bytes32 r, bytes32 s) = vm.sign(pk, _digestFor(verifyingContract, structHash));
        return Sig({ r: r, vs: bytes32(uint256(s) | (uint256(v - 27) << 255)) });
    }

    /// @dev A [`PaymentPoolBase.LaneVoucher`] from its presented amount plus an
    ///      already-produced signature, so a test can present an amount that
    ///      differs from the one it signed over.
    function _laneOf(uint64 amount, Sig memory sig) internal pure returns (PaymentPoolBase.LaneVoucher memory) {
        return _laneOfChained(amount, sig, bytes32(0), 0, 0);
    }

    /// @dev A lane presenting a `PayWord` chain: `preimage` is the released
    ///      value, `chunkPrice` steps above the root the signer committed at
    ///      `chainIndex`. `_laneOf` is the sealed case, with all three zero,
    ///      which resolves to exactly `amount` and walks nothing.
    function _laneOfChained(uint64 amount, Sig memory sig, bytes32 preimage, uint64 chunkPrice, uint8 chainIndex)
        internal
        pure
        returns (PaymentPoolBase.LaneVoucher memory)
    {
        return PaymentPoolBase.LaneVoucher({
            claim: (uint256(amount) << 72) | (uint256(chunkPrice) << 8) | chainIndex,
            r: sig.r,
            vs: sig.vs,
            preimage: preimage
        });
    }

    /// @dev `keccak^(MAX_CHAIN_LENGTH - index)(seed)` — the value a payer
    ///      releases at `index`. At `index == 0` this is the chain root itself,
    ///      which is why a real-root voucher settles its own `cumulative` by
    ///      passing the root as its own preimage.
    function _preimage(bytes32 seed, uint8 index) internal pure returns (bytes32 acc) {
        acc = seed;
        for (uint256 i = 0; i < MAX_CHAIN_LENGTH - uint256(index); i++) {
            acc = keccak256(abi.encodePacked(acc));
        }
    }

    /// @dev `keccak^MAX_CHAIN_LENGTH(seed)` — the head the payer signs into the
    ///      voucher.
    function _chainRoot(bytes32 seed) internal pure returns (bytes32) {
        return _preimage(seed, 0);
    }

    /// @dev Owner-signed capability for `signer`, packed as the
    ///      `(spendingCap, expiry, ownerSig)` triple `_redeemOne` unpacks into
    ///      a `CapabilityReg`.
    function _cap(bytes32 poolId, uint64 spendingCap, uint64 exp) internal view returns (bytes memory) {
        return
            abi.encode(spendingCap, exp, _signCapabilityFor(address(pool), poolId, signer, spendingCap, exp, OWNER_PK));
    }

    function _voucher(bytes32 poolId, uint64 amount) internal view returns (Sig memory) {
        return _signVoucherFor(address(pool), poolId, provider, amount, SIGNER_PK);
    }

    /// @dev A one-lane batch. `redeemMany` is the only redemption entry point,
    ///      so a per-lane test states its lane as a one-entry batch; this keeps
    ///      that at one line. `sig` names the signer and the payee, and the
    ///      contract takes the payee off `msg.sender`.
    ///      Returns `totalPaid`, which is `0` for a transient-empty voucher.
    function _redeemOne(bytes32 poolId, uint64 amount, Sig memory sig, bytes memory capability)
        internal
        returns (uint256 totalPaid)
    {
        PaymentPoolBase.LaneVoucher[] memory v = new PaymentPoolBase.LaneVoucher[](1);
        v[0] = _laneOf(amount, sig);
        return pool.redeemMany(_batch(poolId, _capsOf(capability), v));
    }

    /// @dev A single [`PaymentPoolBase.PoolBatch`], wrapped as the one-element
    ///      array `redeemMany` takes.
    function _batch(
        bytes32 poolId,
        PaymentPoolBase.CapabilityReg[] memory caps,
        PaymentPoolBase.LaneVoucher[] memory vouchers
    ) internal pure returns (PaymentPoolBase.PoolBatch[] memory batches) {
        batches = new PaymentPoolBase.PoolBatch[](1);
        batches[0] = PaymentPoolBase.PoolBatch({ poolId: poolId, capabilities: caps, vouchers: vouchers });
    }

    // -----------------------------------------------------------------
    // redeem — registration
    // -----------------------------------------------------------------

    function test_redeem_registersSignerOnFirstUse_thenVoucherOnly() public {
        bytes32 id = _open();

        // First redeem carries the capability; it registers `signer`.
        vm.prank(provider);
        _redeemOne(id, 300e6, _voucher(id, 300e6), _cap(id, SPENDING_CAP, expiry));

        (uint64 cap, uint64 exp, uint64 spent) = _authorized(id, signer);
        assertEq(cap, SPENDING_CAP, "cap stored");
        assertEq(uint256(exp), uint256(expiry), "expiry stored");
        assertEq(spent, 300e6, "spent advanced by paid");

        // Second redeem omits the capability (empty bytes) and still works.
        vm.prank(provider);
        _redeemOne(id, 500e6, _voucher(id, 500e6), "");

        (,, uint64 spent2) = _authorized(id, signer);
        assertEq(spent2, 500e6, "voucher-only redeem advanced spent");
    }

    /// A bad owner signature registers nothing and is reported. The voucher
    /// then rides no registration, so it is transient-empty and pays nothing.
    function test_redeem_firstRedeem_skipsBadCapabilitySig() public {
        bytes32 id = _open();
        // The tuple advertises SPENDING_CAP but the signature is over a
        // different cap → recovery misses the owner.
        bytes memory ownerSig = _signCapabilityFor(address(pool), id, signer, 999e6, expiry, OWNER_PK);
        bytes memory badCap = abi.encode(SPENDING_CAP, expiry, ownerSig);

        vm.prank(provider);
        _expectRejected(address(pool), provider, id, 0, PaymentPoolBase.RejectReason.InvalidCapabilitySignature);
        uint256 paid = _redeemOne(id, 300e6, _voucher(id, 300e6), badCap);

        assertEq(paid, 0, "nothing pays");
        (uint64 cap,,) = _authorized(id, signer);
        assertEq(cap, 0, "nothing registers");
    }

    function test_redeem_firstRedeem_skipsCapabilityForOtherOwner() public {
        bytes32 id = _open();
        // Capability signed by a non-owner key.
        bytes memory ownerSig = _signCapabilityFor(address(pool), id, signer, SPENDING_CAP, expiry, STRANGER_PK);
        bytes memory cap = abi.encode(SPENDING_CAP, expiry, ownerSig);

        vm.prank(provider);
        _expectRejected(address(pool), provider, id, 0, PaymentPoolBase.RejectReason.InvalidCapabilitySignature);
        uint256 paid = _redeemOne(id, 300e6, _voucher(id, 300e6), cap);
        assertEq(paid, 0, "nothing pays");
    }

    // -----------------------------------------------------------------
    // redeem — cumulative min(desired, capRoom, remaining)
    // -----------------------------------------------------------------

    function test_redeem_paysCumulativeMinusPaid() public {
        bytes32 id = _open();
        // Register with a generous cap so the increment is the only bound.
        vm.prank(provider);
        _redeemOne(id, 300e6, _voucher(id, 300e6), _cap(id, 1000e6, expiry));

        assertEq(_settledTo(provider), 300e6, "first pays full cumulative");

        vm.prank(provider);
        vm.expectEmit(true, true, true, true, address(pool));
        emit PoolRedeemed(id, provider, _settled(signer, 500e6));
        _redeemOne(id, 500e6, _voucher(id, 500e6), "");

        uint64 wAmount = pool.getWatermark(id, signer, provider);
        assertEq(wAmount, 500e6, "watermark tracks cumulative paid");
        assertEq(_settledTo(provider), 500e6, "second pays only the increment");
    }

    function test_redeem_partialOnDrain_isRetriable() public {
        bytes32 id = _open(); // deposit 1000e6
        // Cap exceeds deposit, so the pool balance is the binding limit.
        vm.prank(provider);
        _redeemOne(id, 1500e6, _voucher(id, 1500e6), _cap(id, 2000e6, expiry));

        assertEq(pool.getWatermark(id, signer, provider), 1000e6, "drained pool pays only remaining deposit");
        assertEq(pool.getPool(id).totalRedeemed, 1000e6);

        // Owner tops up; re-presenting the SAME voucher collects the rest.
        vm.prank(owner);
        pool.topUp(id, 500e6);

        vm.prank(provider);
        _redeemOne(id, 1500e6, _voucher(id, 1500e6), "");

        assertEq(
            pool.getWatermark(id, signer, provider),
            1500e6,
            "watermark advanced by paid, not cumulative; retry collects rest"
        );
    }

    function test_redeem_capRoomBounds() public {
        bytes32 id = _open();
        // Cap 500e6 < voucher cumulative 600e6: pays only up to the cap.
        vm.prank(provider);
        _redeemOne(id, 600e6, _voucher(id, 600e6), _cap(id, SPENDING_CAP, expiry));

        (,, uint64 spent) = _authorized(id, signer);
        assertEq(spent, SPENDING_CAP, "paid capped at cap - spent");
        uint64 wAmount = pool.getWatermark(id, signer, provider);
        assertEq(wAmount, SPENDING_CAP);

        // A further voucher fully over cap is transient-empty: it pays 0 and
        // writes nothing, rather than reverting.
        uint256 settledBefore = _settledTo(provider);
        vm.prank(provider);
        uint256 paid = _redeemOne(id, 700e6, _voucher(id, 700e6), "");
        assertEq(paid, 0, "cap-reached lane pays nothing");
        assertEq(_settledTo(provider), settledBefore, "and credits the payee nothing");
    }

    function test_redeem_staleOrZeroVoucherPaysNothing() public {
        bytes32 id = _open();
        vm.prank(provider);
        _redeemOne(id, 300e6, _voucher(id, 300e6), _cap(id, 1000e6, expiry));

        uint256 redeemedBefore = pool.getPool(id).totalRedeemed;

        // Re-present the same cumulative → no increment → pays 0, no state.
        vm.prank(provider);
        uint256 paid = _redeemOne(id, 300e6, _voucher(id, 300e6), "");
        assertEq(paid, 0, "a stale voucher pays nothing");

        assertEq(pool.getPool(id).totalRedeemed, redeemedBefore, "stale voucher writes no state");
    }

    // -----------------------------------------------------------------
    // redeem — a signer's first lane and its later lanes
    // -----------------------------------------------------------------

    /// @dev Redeem `amount` of `signer`'s voucher at `payee`, under a generous
    ///      capability.
    function _redeemAt(bytes32 id, address payee, uint64 amount) internal returns (uint256) {
        Sig memory sig = _signVoucherFor(address(pool), id, payee, amount, SIGNER_PK);
        bytes memory cap = _cap(id, DEPOSIT, expiry);
        vm.prank(payee);
        return _redeemOne(id, amount, sig, cap);
    }

    /// The first provider to redeem holds the lane in the signer's slot. Every
    /// other provider advances a lane of its own, and all of them share the
    /// signer's `spent`.
    function test_redeem_eachProviderAdvancesItsOwnLane() public {
        bytes32 id = _open();
        address provider2 = address(0xCAFE);
        address provider3 = address(0xF00D);

        assertEq(_redeemAt(id, provider, 100e6), 100e6);
        assertEq(_redeemAt(id, provider2, 50e6), 50e6, "a lower cumulative pays on a fresh lane");
        assertEq(_redeemAt(id, provider3, 100e6), 100e6);
        assertEq(_redeemAt(id, provider2, 80e6), 30e6, "the second lane resumes from its own watermark");
        assertEq(_redeemAt(id, provider, 130e6), 30e6, "the first provider keeps its lane");

        assertEq(pool.getWatermark(id, signer, provider), 130e6);
        assertEq(pool.getWatermark(id, signer, provider2), 80e6);
        assertEq(pool.getWatermark(id, signer, provider3), 100e6);
        (,, uint64 spent) = _authorized(id, signer);
        assertEq(spent, 310e6, "spent sums every lane");
    }

    /// Two providers whose addresses share the low 80 bits share the first
    /// lane: the second is paid only above what the first took, so the signer
    /// never pays more than one of them was owed.
    function test_redeem_providersWithOneTagShareTheFirstLane() public {
        bytes32 id = _open();
        address twin = address(uint160(provider) | (uint160(1) << 80));

        assertEq(_redeemAt(id, provider, 100e6), 100e6);
        assertEq(_redeemAt(id, twin, 100e6), 0, "the shared lane is already paid to this claim");
        assertEq(_redeemAt(id, twin, 140e6), 40e6, "and pays the twin only the rest");
        assertEq(pool.getWatermark(id, signer, provider), 140e6);
        assertEq(pool.getWatermark(id, signer, twin), 140e6);
    }

    /// The slot stores a cap past `uint48` and an expiry past `uint32` as the
    /// largest it holds. The signature covers the terms as signed.
    function test_redeem_storesOverwideTermsAsTheLargest() public {
        bytes32 id = _open();
        vm.prank(provider);
        uint256 paid = _redeemOne(id, 300e6, _voucher(id, 300e6), _cap(id, type(uint64).max, type(uint64).max));
        assertEq(paid, 300e6);
        (uint64 cap, uint64 exp,) = _authorized(id, signer);
        assertEq(cap, type(uint48).max);
        assertEq(exp, type(uint32).max);

        // The same capability again raises nothing, so it is not verified.
        bytes memory unsigned = abi.encode(type(uint64).max, type(uint64).max, hex"00");
        vm.prank(provider);
        assertEq(_redeemOne(id, 400e6, _voucher(id, 400e6), unsigned), 100e6);
    }

    // -----------------------------------------------------------------
    // redeem — structural rejections
    // -----------------------------------------------------------------

    /// A voucher names its payee in the signed payload, and the contract
    /// rebuilds that payload with `msg.sender`. A node presenting another
    /// node's voucher therefore recovers a stranger's key, which the capability
    /// beside it does not name.
    function test_redeem_rejectsWhenCallerIsNotTheVouchersPayee() public {
        bytes32 id = _open();
        vm.prank(stranger);
        _expectRejected(address(pool), stranger, id, 0, PaymentPoolBase.RejectReason.InvalidCapabilitySignature);
        uint256 paid = _redeemOne(id, 300e6, _voucher(id, 300e6), _cap(id, SPENDING_CAP, expiry));
        assertEq(paid, 0, "another node's voucher pays nothing");
        uint64 wAmount = pool.getWatermark(id, signer, stranger);
        assertEq(wAmount, 0, "and advances no lane");
    }

    /// A voucher signed over a different amount than presented recovers a
    /// stranger's key. The capability beside it names the real signer, so it
    /// registers nobody.
    function test_redeem_rejectsBadVoucherSig() public {
        bytes32 id = _open();
        Sig memory sig = _voucher(id, 300e6);
        vm.prank(provider);
        _expectRejected(address(pool), provider, id, 0, PaymentPoolBase.RejectReason.InvalidCapabilitySignature);
        uint256 paid = _redeemOne(id, 301e6, sig, _cap(id, SPENDING_CAP, expiry));
        assertEq(paid, 0, "a bad voucher signature pays nothing");
        (uint64 cap,, uint64 spent) = _authorized(id, signer);
        assertEq(cap, 0, "nothing registers");
        assertEq(spent, 0, "and nothing is spent");
    }

    /// A malformed voucher signature recovers no key. A capability the owner
    /// signed for the zero address does not make such a voucher payable.
    function test_redeem_zeroAddressCapabilityPaysNoMalformedVoucher() public {
        bytes32 id = _open();
        bytes memory cap = abi.encode(
            SPENDING_CAP, expiry, _signCapabilityFor(address(pool), id, address(0), SPENDING_CAP, expiry, OWNER_PK)
        );
        vm.prank(provider);
        _expectRejected(address(pool), provider, id, 0, PaymentPoolBase.RejectReason.InvalidVoucherSignature);
        uint256 paid = _redeemOne(id, 300e6, Sig({ r: bytes32(0), vs: bytes32(0) }), cap);
        assertEq(paid, 0);
        (uint64 registered,,) = _authorized(id, address(0));
        assertEq(registered, 0, "the zero address never registers");
    }

    /// @notice A zero-cap or already-expired capability is never recorded, so
    ///         it cannot take the signer's one registration slot ahead of the
    ///         live capability the node served against.
    function test_redeem_deadCapabilityDoesNotClaimTheSlot() public {
        bytes32 id = _open();
        vm.prank(provider);
        _redeemOne(id, 300e6, _voucher(id, 300e6), _cap(id, 0, expiry));
        uint64 past = uint64(block.timestamp);
        vm.prank(provider);
        _redeemOne(id, 300e6, _voucher(id, 300e6), _cap(id, 1000e6, past));
        (uint64 cap,,) = _authorized(id, signer);
        assertEq(cap, 0, "neither dead capability was recorded");

        vm.prank(provider);
        uint256 paid = _redeemOne(id, 300e6, _voucher(id, 300e6), _cap(id, 1000e6, expiry));
        assertEq(paid, 300e6, "the live capability still registers and pays");
    }

    function test_redeem_expiredCapabilityPaysNothing() public {
        bytes32 id = _open();
        uint64 nearExpiry = uint64(block.timestamp + 1 days);
        // Register + pay while valid.
        vm.prank(provider);
        _redeemOne(
            id,
            300e6,
            _voucher(id, 300e6),
            abi.encode(
                uint64(1000e6), nearExpiry, _signCapabilityFor(address(pool), id, signer, 1000e6, nearExpiry, OWNER_PK)
            )
        );

        // After expiry a higher voucher is transient-empty: pays 0, no revert.
        vm.warp(block.timestamp + 2 days);
        vm.prank(provider);
        uint256 paid = _redeemOne(id, 500e6, _voucher(id, 500e6), "");
        assertEq(paid, 0, "an expired capability pays nothing");
    }

    function test_redeem_rejectsClosedPool() public {
        PaymentPoolHarness harness = _harness();
        vm.prank(owner);
        bytes32 id = harness.openPool(DEPOSIT);

        harness.forceStatus(id, PaymentPoolBase.Status.Closed);

        PaymentPoolBase.CapabilityReg[] memory caps = new PaymentPoolBase.CapabilityReg[](1);
        caps[0] = _reg({
            spendingCap: SPENDING_CAP,
            expiry: expiry,
            ownerSig: _signCapabilityFor(address(harness), id, signer, SPENDING_CAP, expiry, OWNER_PK)
        });
        PaymentPoolBase.LaneVoucher[] memory vouchers = new PaymentPoolBase.LaneVoucher[](1);
        vouchers[0] = _laneOf(300e6, _signVoucherFor(address(harness), id, provider, 300e6, SIGNER_PK));
        vm.prank(provider);
        _expectRejected(address(harness), provider, id, 0, PaymentPoolBase.RejectReason.PoolClosed);
        uint256 paid = harness.redeemMany(_batch(id, caps, vouchers));
        assertEq(paid, 0, "a closed pool pays nothing");
        assertEq(harness.getAuthorization(id, signer).cap, 0, "and registers no signer");
    }

    function test_redeem_allowedDuringClosingBeforeDeadline() public {
        bytes32 id = _open();

        vm.prank(provider);
        _redeemOne(id, 100e6, _voucher(id, 100e6), _cap(id, SPENDING_CAP, expiry));

        vm.prank(owner);
        pool.closePool(id);

        // Still inside the grace window: redeem succeeds.
        vm.prank(provider);
        _redeemOne(id, 200e6, _voucher(id, 200e6), "");
        assertEq(pool.getPool(id).totalRedeemed, 200e6);

        // Past the deadline: the group is rejected as `PoolClosed`.
        vm.warp(block.timestamp + DISPUTE_WINDOW);
        vm.prank(provider);
        _expectRejected(address(pool), provider, id, 0, PaymentPoolBase.RejectReason.PoolClosed);
        uint256 paid = _redeemOne(id, 300e6, _voucher(id, 300e6), "");
        assertEq(paid, 0, "past the deadline nothing pays");
        assertEq(pool.getPool(id).totalRedeemed, 200e6);
    }

    // -----------------------------------------------------------------
    // redeem — payout
    // -----------------------------------------------------------------

    /// @notice A redemption moves no USDC to anyone but the caller, so it
    ///         needs no allowance: the pool holds none after a payout.
    function test_redeem_leavesNoAllowance() public {
        bytes32 id = _open();
        vm.prank(provider);
        _redeemOne(id, 400e6, _voucher(id, 400e6), _cap(id, SPENDING_CAP, expiry));
        assertEq(usdc.allowance(address(pool), address(messenger)), 0, "no standing allowance to the bridge");
        assertEq(usdc.allowance(address(pool), provider), 0, "no standing allowance to the payee");
    }

    // -----------------------------------------------------------------
    // redeem — ERC-1271 signers
    // -----------------------------------------------------------------

    /// A voucher signer must be an EOA. The compact `(r, vs)` pair recovers
    /// through `ecrecover` alone, so a smart account cannot sign vouchers even
    /// when its owner key produced a signature it would honour under ERC-1271:
    /// recovery yields the owner key's address, not the wallet's. This is the
    /// cost of the static calldata layout, and it is paid deliberately — the
    /// narrower lane is what lowers the smallest redeemable lane balance.
    function test_redeem_rejectsErc1271VoucherSigner() public {
        MockERC1271Wallet wallet = new MockERC1271Wallet(signer);
        bytes32 id = _open();

        bytes memory cap = abi.encode(
            SPENDING_CAP, expiry, _signCapabilityFor(address(pool), id, address(wallet), SPENDING_CAP, expiry, OWNER_PK)
        );
        Sig memory sig = _voucher(id, 300e6);

        vm.prank(provider);
        _expectRejected(address(pool), provider, id, 0, PaymentPoolBase.RejectReason.InvalidCapabilitySignature);
        uint256 paid = _redeemOne(id, 300e6, sig, cap);
        assertEq(paid, 0, "an ERC-1271 voucher signer pays nothing");
    }

    /// Capability signatures are ECDSA only. A smart-account owner's key
    /// signature is refused even when the wallet would honour it under
    /// ERC-1271; the wallet delegates through `setIssuer` instead.
    function test_redeem_rejectsErc1271CapabilityOwner() public {
        bytes32 id = _openAsWallet(new MockERC1271Wallet(owner));

        bytes memory cap = abi.encode(
            SPENDING_CAP, expiry, _signCapabilityFor(address(pool), id, signer, SPENDING_CAP, expiry, OWNER_PK)
        );
        Sig memory sig = _signVoucherFor(address(pool), id, provider, 300e6, SIGNER_PK);

        vm.prank(provider);
        _expectRejected(address(pool), provider, id, 0, PaymentPoolBase.RejectReason.InvalidCapabilitySignature);
        assertEq(_redeemOne(id, 300e6, sig, cap), 0);
        (uint64 cap2,,) = _authorized(id, signer);
        assertEq(cap2, 0, "an ERC-1271 owner signature registers nothing");
    }

    /// A key the owner never named is rejected like any bad signature, and
    /// the rest of the batch still pays.
    function test_redeem_rejectsCapabilityFromAKeyNeverAnIssuer() public {
        bytes32 id = _open();
        vm.prank(provider);
        _expectRejected(address(pool), provider, id, 0, PaymentPoolBase.RejectReason.InvalidCapabilitySignature);
        uint256 paid = _redeemOne(id, 300e6, _voucher(id, 300e6), _issuerCap(id, signer));
        assertEq(paid, 0);
    }

    /// A smart-account owner makes its owner key an issuer with one ordinary
    /// call, and capabilities that key signs register.
    function test_redeem_smartAccountOwnerDelegatesThroughIssuer() public {
        MockERC1271Wallet wallet = new MockERC1271Wallet(owner);
        bytes32 id = _openAsWallet(wallet);
        vm.prank(address(wallet));
        pool.setIssuer(id, owner);

        bytes memory cap = abi.encode(
            SPENDING_CAP, expiry, _signCapabilityFor(address(pool), id, signer, SPENDING_CAP, expiry, OWNER_PK)
        );
        Sig memory sig = _signVoucherFor(address(pool), id, provider, 300e6, SIGNER_PK);

        vm.prank(provider);
        assertEq(_redeemOne(id, 300e6, sig, cap), 300e6);
    }

    /// @dev Open a pool owned by `wallet`, funded from this contract.
    function _openAsWallet(MockERC1271Wallet wallet) internal returns (bytes32 id) {
        usdc.transfer(address(wallet), 10_000e6);
        vm.prank(address(wallet));
        usdc.approve(address(pool), type(uint256).max);
        vm.prank(address(wallet));
        id = pool.openPool(DEPOSIT);
    }

    // -----------------------------------------------------------------
    // Issuers
    // -----------------------------------------------------------------

    /// @dev The issuer key the tests below delegate to.
    function _issuer() internal pure returns (address) {
        return vm.addr(STRANGER_PK);
    }

    /// @dev A `_cap(...)` blob signed by the issuer key.
    function _issuerCap(bytes32 id, address signer_) internal view returns (bytes memory) {
        return abi.encode(
            SPENDING_CAP, expiry, _signCapabilityFor(address(pool), id, signer_, SPENDING_CAP, expiry, STRANGER_PK)
        );
    }

    function test_setIssuer_marksActiveAndEmits() public {
        bytes32 id = _open();
        vm.expectEmit(true, true, false, false, address(pool));
        emit PaymentPoolBase.IssuerSet(id, _issuer());
        vm.prank(owner);
        pool.setIssuer(id, _issuer());

        assertEq(pool.issuerValidUntil(id, _issuer()), type(uint64).max);
        assertTrue(pool.isIssuer(id, _issuer()));
        assertFalse(pool.isIssuer(id, stranger), "a key never set is no issuer");
    }

    function test_setIssuer_onlyOwner() public {
        bytes32 id = _open();
        vm.prank(_issuer());
        vm.expectRevert(PaymentPoolBase.NotPoolOwner.selector);
        pool.setIssuer(id, _issuer());
    }

    function test_setIssuer_rejectsZeroAddress() public {
        bytes32 id = _open();
        vm.prank(owner);
        vm.expectRevert(PaymentPoolBase.ZeroAddress.selector);
        pool.setIssuer(id, address(0));
    }

    function test_redeem_acceptsIssuerSignedCapability() public {
        bytes32 id = _open();
        vm.prank(owner);
        pool.setIssuer(id, _issuer());

        vm.prank(provider);
        uint256 paid = _redeemOne(id, 300e6, _voucher(id, 300e6), _issuerCap(id, signer));
        assertEq(paid, 300e6);
        (uint64 cap,,) = _authorized(id, signer);
        assertEq(cap, SPENDING_CAP);
    }

    function test_revokeIssuer_waitsOutTheDisputeWindow() public {
        bytes32 id = _open();
        vm.prank(owner);
        pool.setIssuer(id, _issuer());

        uint64 validUntil = uint64(block.timestamp + DISPUTE_WINDOW);
        vm.expectEmit(true, true, false, true, address(pool));
        emit PaymentPoolBase.IssuerRevoked(id, _issuer(), validUntil);
        vm.prank(owner);
        pool.revokeIssuer(id, _issuer());
        assertEq(pool.issuerValidUntil(id, _issuer()), validUntil);

        // At the deadline a capability the issuer signed still registers.
        vm.warp(validUntil);
        assertTrue(pool.isIssuer(id, _issuer()));
        vm.prank(provider);
        uint256 paid = _redeemOne(id, 300e6, _voucher(id, 300e6), _issuerCap(id, signer));
        assertEq(paid, 300e6, "registrable until validUntil");
    }

    /// Past its `validUntil` a revoked issuer's capability registers nothing
    /// and does not revert, so the rest of the batch still pays.
    function test_redeem_lapsedIssuerCapabilitySkipsWithoutRevert() public {
        bytes32 id = _open();
        vm.prank(owner);
        pool.setIssuer(id, _issuer());
        vm.prank(owner);
        pool.revokeIssuer(id, _issuer());
        vm.warp(block.timestamp + DISPUTE_WINDOW + 1);
        assertFalse(pool.isIssuer(id, _issuer()));

        address signer2 = vm.addr(SIGNER_PK + 1);
        PaymentPoolBase.CapabilityReg[] memory caps = new PaymentPoolBase.CapabilityReg[](2);
        caps[0] = _reg({
            spendingCap: SPENDING_CAP,
            expiry: expiry,
            ownerSig: _signCapabilityFor(address(pool), id, signer, SPENDING_CAP, expiry, STRANGER_PK)
        });
        caps[1] = _reg({
            spendingCap: SPENDING_CAP,
            expiry: expiry,
            ownerSig: _signCapabilityFor(address(pool), id, signer2, SPENDING_CAP, expiry, OWNER_PK)
        });
        PaymentPoolBase.LaneVoucher[] memory vouchers = new PaymentPoolBase.LaneVoucher[](2);
        vouchers[0] = _laneOf(300e6, _voucher(id, 300e6));
        vouchers[1] = _laneOf(200e6, _signVoucherFor(address(pool), id, provider, 200e6, SIGNER_PK + 1));

        vm.prank(provider);
        uint256 paid = pool.redeemMany(_batch(id, caps, vouchers));
        assertEq(paid, 200e6, "only the owner-signed lane pays");
        (uint64 cap,,) = _authorized(id, signer);
        assertEq(cap, 0, "lapsed issuer registers nothing");
    }

    function test_revokeIssuer_onlyOwner() public {
        bytes32 id = _open();
        vm.prank(owner);
        pool.setIssuer(id, _issuer());
        vm.prank(_issuer());
        vm.expectRevert(PaymentPoolBase.NotPoolOwner.selector);
        pool.revokeIssuer(id, _issuer());
    }

    /// Revoking a key that is not active reverts, so a second revoke cannot
    /// push an issuer's deadline out.
    function test_revokeIssuer_requiresActiveIssuer() public {
        bytes32 id = _open();
        vm.prank(owner);
        vm.expectRevert(PaymentPoolBase.IssuerNotActive.selector);
        pool.revokeIssuer(id, _issuer());

        vm.prank(owner);
        pool.setIssuer(id, _issuer());
        vm.prank(owner);
        pool.revokeIssuer(id, _issuer());
        vm.warp(block.timestamp + 1);
        vm.prank(owner);
        vm.expectRevert(PaymentPoolBase.IssuerNotActive.selector);
        pool.revokeIssuer(id, _issuer());
    }

    /// Rotation: set the new key, then revoke the old one. Both sign until the
    /// old key's deadline.
    function test_issuer_rotationKeepsBothKeysValid() public {
        bytes32 id = _open();
        address next = vm.addr(STRANGER_PK + 1);
        vm.startPrank(owner);
        pool.setIssuer(id, _issuer());
        pool.setIssuer(id, next);
        pool.revokeIssuer(id, _issuer());
        vm.stopPrank();
        assertTrue(pool.isIssuer(id, _issuer()));
        assertTrue(pool.isIssuer(id, next));

        bytes32[] memory ids = new bytes32[](2);
        ids[0] = id;
        ids[1] = id;
        address[] memory keys = new address[](2);
        keys[0] = _issuer();
        keys[1] = next;
        uint64[] memory validUntil = pool.getIssuers(ids, keys);
        assertEq(validUntil[0], uint64(block.timestamp + DISPUTE_WINDOW));
        assertEq(validUntil[1], type(uint64).max);
    }

    function test_getIssuers_revertsOnLengthMismatch() public {
        vm.expectRevert(PaymentPoolBase.LengthMismatch.selector);
        pool.getIssuers(new bytes32[](1), new address[](0));
    }

    /// An issuer signs capabilities and nothing else.
    function test_issuer_cannotCloseThePool() public {
        bytes32 id = _open();
        vm.prank(owner);
        pool.setIssuer(id, _issuer());
        vm.prank(_issuer());
        vm.expectRevert(PaymentPoolBase.NotPoolOwner.selector);
        pool.closePool(id);
    }

    /// @notice A capability the owner's key signed stays valid when the owner
    ///         later attaches code that rejects ERC-1271 checks, so the owner
    ///         cannot revoke it after nodes served against it.
    function test_redeem_ownerCodeCannotRevokeEcdsaCapability() public {
        bytes32 id = _open();
        vm.etch(owner, address(new RejectingWallet()).code);

        vm.prank(provider);
        uint256 paid = _redeemOne(id, 300e6, _voucher(id, 300e6), _cap(id, SPENDING_CAP, expiry));
        assertEq(paid, 300e6);
    }

    function testFuzz_redeem_splitsTheWholePayment(uint64 amount) public {
        amount = uint64(bound(amount, 1, DEPOSIT));

        bytes32 id = _open();
        Sig memory sig = _voucher(id, amount);
        bytes memory cap = _cap(id, DEPOSIT, expiry);
        vm.prank(provider);
        _redeemOne(id, amount, sig, cap);
        uint64 wAmount = pool.getWatermark(id, signer, provider);
        assertEq(wAmount, amount, "cumulative always settles");
        assertEq(pool.unsweptFees() + usdc.balanceOf(provider), amount, "the payout splits the whole payment");
        assertEq(usdc.balanceOf(provider), _share(amount), "operator share rounds down");
    }

    // -----------------------------------------------------------------
    // PayWord hash chain (ADR 003 § Hash-chain metering)
    // -----------------------------------------------------------------

    /// @dev The payer's per-lane seed for these tests. Real seeds are derived
    ///      per `(pool, signer, provider)` lane; here one is enough, because
    ///      every test drives a single lane.
    bytes32 internal constant SEED = keccak256("decdn/test/payword/seed");
    /// @dev One chunk of delivery (one MiB), priced at the expected market rate.
    uint64 internal constant CHUNK_PRICE = 10;

    /// @dev One chained lane's inputs, as a memory struct rather than a
    ///      parameter list: coverage compiles this file without the IR
    ///      pipeline, where the loose values exceed the stack.
    struct Chained {
        uint64 amount;
        bytes32 root;
        uint64 chunkPrice;
        bytes32 preimage;
        uint8 index;
    }

    /// @dev Redeem one chained lane: sign `(amount, root, price)`, then
    ///      present it extended by the preimage at `index`. Pass an empty
    ///      `cap` once the signer is already registered.
    function _redeemChained(bytes32 id, Chained memory c, bytes memory cap) internal returns (uint256) {
        PaymentPoolBase.LaneVoucher[] memory v = new PaymentPoolBase.LaneVoucher[](1);
        v[0] = _laneOfChained(
            c.amount,
            _signVoucherChained(address(pool), id, provider, c.amount, c.root, c.chunkPrice, SIGNER_PK),
            c.preimage,
            c.chunkPrice,
            c.index
        );
        return pool.redeemMany(_batch(id, _capsOf(cap), v));
    }

    function _chained(uint64 amount, bytes32 root, uint64 chunkPrice, bytes32 preimage, uint8 index)
        internal
        pure
        returns (Chained memory)
    {
        return Chained({ amount: amount, root: root, chunkPrice: chunkPrice, preimage: preimage, index: index });
    }

    /// @dev The `CapabilityReg[]` a `_cap(...)` blob unpacks into — empty when
    ///      the signer is already registered.
    function _capsOf(bytes memory capability) internal pure returns (PaymentPoolBase.CapabilityReg[] memory caps) {
        caps = new PaymentPoolBase.CapabilityReg[](capability.length == 0 ? 0 : 1);
        if (capability.length != 0) {
            (uint64 spendingCap, uint64 exp, bytes memory ownerSig) = abi.decode(capability, (uint64, uint64, bytes));
            caps[0] = _reg({ spendingCap: spendingCap, expiry: exp, ownerSig: ownerSig });
        }
    }

    /// @notice The cooperative close. A sealed voucher — zero root, zero index,
    ///         zero preimage, zero price — settles exactly its `cumulative`
    ///         through the ordinary walk, with no branch testing
    ///         `chainRoot == 0` anywhere in the contract.
    function test_redeem_payWord_sealedVoucherSettlesExactlyItsAmount() public {
        bytes32 id = _open();
        vm.prank(provider);
        _redeemChained(id, _chained(5000, bytes32(0), 0, bytes32(0), 0), _cap(id, DEPOSIT, expiry));

        uint64 wAmount = pool.getWatermark(id, signer, provider);
        assertEq(wAmount, 5000, "a sealed voucher settles exactly its cumulative");
    }

    /// @notice Nothing hashes to zero, so a sealed voucher cannot be redeemed
    ///         at any index above 0. This is what makes the zero root a safe
    ///         sentinel rather than a special case.
    function test_redeem_payWord_sealedVoucherRejectedAtAnyIndexAboveZero() public {
        bytes32 id = _open();
        bytes memory cap = _cap(id, DEPOSIT, expiry);
        vm.prank(provider);
        _expectRejected(address(pool), provider, id, 0, PaymentPoolBase.RejectReason.InvalidCapabilitySignature);
        uint256 paid = _redeemChained(id, _chained(5000, bytes32(0), CHUNK_PRICE, _preimage(SEED, 1), 1), cap);
        assertEq(paid, 0);
    }

    /// @notice A REAL-root voucher settles its own `cumulative` the same way a
    ///         sealed one does: the node submits the root as its own preimage
    ///         at index 0 and the walk runs zero times. Both shapes reach
    ///         "settle the signed amount" through one check.
    function test_redeem_payWord_realRootAtIndexZeroSettlesExactlyItsAmount() public {
        bytes32 id = _open();
        bytes32 root = _chainRoot(SEED);
        vm.prank(provider);
        _redeemChained(id, _chained(5000, root, CHUNK_PRICE, root, 0), _cap(id, DEPOSIT, expiry));

        uint64 wAmount = pool.getWatermark(id, signer, provider);
        assertEq(wAmount, 5000, "index 0 adds no increment");
    }

    /// @notice One tick pays one `chunkPrice` over the anchor.
    function test_redeem_payWord_oneTickExtendsTheAnchorByOneChunk() public {
        bytes32 id = _open();
        bytes32 root = _chainRoot(SEED);
        vm.prank(provider);
        _redeemChained(id, _chained(5000, root, CHUNK_PRICE, _preimage(SEED, 1), 1), _cap(id, DEPOSIT, expiry));

        uint64 wAmount = pool.getWatermark(id, signer, provider);
        assertEq(wAmount, 5000 + CHUNK_PRICE, "one chunk of price over the anchor");
    }

    /// @notice The full-depth walk: a payer that abandons a stream mid-chain
    ///         leaves the node a claim worth 255 chunks over its anchor, and
    ///         every one of them is provable in a bounded 255 keccaks.
    function test_redeem_payWord_fullDepthWalkAtMaxChainLength() public {
        bytes32 id = _open();
        bytes32 root = _chainRoot(SEED);
        bytes memory cap = _cap(id, DEPOSIT, expiry);
        vm.prank(provider);
        _redeemChained(id, _chained(5000, root, CHUNK_PRICE, _preimage(SEED, MAX_CHAIN_LENGTH), MAX_CHAIN_LENGTH), cap);

        uint64 wAmount = pool.getWatermark(id, signer, provider);
        assertEq(wAmount, 5000 + uint64(MAX_CHAIN_LENGTH) * CHUNK_PRICE, "255 chunks over the anchor");
    }

    /// @notice Every bit of the packed `claim` above the price is the signed
    ///         amount, so a stray high bit recovers a stranger's key rather than
    ///         being masked away. An index past 255 has no encoding.
    function test_redeem_payWord_strayHighClaimBitIsRejected() public {
        bytes32 id = _open();
        bytes32 root = _chainRoot(SEED);
        Sig memory sig = _signVoucherChained(address(pool), id, provider, 5000, root, CHUNK_PRICE, SIGNER_PK);
        PaymentPoolBase.LaneVoucher[] memory v = new PaymentPoolBase.LaneVoucher[](1);
        v[0] = _laneOfChained(5000, sig, root, CHUNK_PRICE, 0);
        // The lowest bit above a `uint64` amount.
        v[0].claim |= uint256(1) << 136;

        vm.prank(provider);
        _expectRejected(address(pool), provider, id, 0, PaymentPoolBase.RejectReason.InvalidCapabilitySignature);
        uint256 paid = pool.redeemMany(_batch(id, _capsOf(_cap(id, DEPOSIT, expiry)), v));
        assertEq(paid, 0);
    }

    /// @notice A preimage from another chain is caller error, not transient
    ///         pool state, so it is reported as a rejection — unlike a
    ///         zero-paying voucher, which is skipped silently.
    function test_redeem_payWord_foreignPreimageIsRejected() public {
        bytes32 id = _open();
        bytes32 root = _chainRoot(SEED);
        bytes memory cap = _cap(id, DEPOSIT, expiry);
        vm.prank(provider);
        _expectRejected(address(pool), provider, id, 0, PaymentPoolBase.RejectReason.InvalidCapabilitySignature);
        uint256 paid = _redeemChained(id, _chained(5000, root, CHUNK_PRICE, _preimage(keccak256("other"), 3), 3), cap);
        assertEq(paid, 0);
    }

    /// @notice A shallower preimage cannot be passed off as a deeper one:
    ///         reaching the root takes the hashes it takes.
    function test_redeem_payWord_shallowerPreimageCannotClaimADeeperIndex() public {
        bytes32 id = _open();
        bytes32 root = _chainRoot(SEED);
        bytes memory cap = _cap(id, DEPOSIT, expiry);
        vm.prank(provider);
        _expectRejected(address(pool), provider, id, 0, PaymentPoolBase.RejectReason.InvalidCapabilitySignature);
        uint256 paid = _redeemChained(id, _chained(5000, root, CHUNK_PRICE, _preimage(SEED, 4), 5), cap);
        assertEq(paid, 0);
    }

    /// @notice Rollover, both ways round. Redeeming the retired chain and then
    ///         the folded voucher collects exactly what redeeming only the
    ///         folded voucher collects — because payment is `claimed - paid`,
    ///         so the second call is already net of the first.
    function test_redeem_payWord_rolloverOldThenNewEqualsNewOnly() public {
        bytes32 rootA = _chainRoot(SEED);
        bytes32 rootB = _chainRoot(keccak256("decdn/test/payword/seed2"));
        uint64 anchor = 5000;
        uint8 reached = 4;
        uint64 folded = anchor + uint64(reached) * CHUNK_PRICE;

        // Path 1: redeem the retired chain at its frontier, then the fold.
        bytes32 idA = _open();
        vm.startPrank(provider);
        _redeemChained(
            idA, _chained(anchor, rootA, CHUNK_PRICE, _preimage(SEED, reached), reached), _cap(idA, DEPOSIT, expiry)
        );
        _redeemChained(idA, _chained(folded, rootB, CHUNK_PRICE, rootB, 0), "");
        vm.stopPrank();
        uint64 amountA = pool.getWatermark(idA, signer, provider);

        // Path 2: skip the retired chain and redeem only the fold.
        bytes32 idB = _open();
        vm.prank(provider);
        _redeemChained(idB, _chained(folded, rootB, CHUNK_PRICE, rootB, 0), _cap(idB, DEPOSIT, expiry));
        uint64 amountB = pool.getWatermark(idB, signer, provider);

        assertEq(amountA, folded, "old-then-new lands on the folded total");
        assertEq(amountA, amountB, "both redemption orders collect the same total");
    }

    /// @notice A superseded chain pays 0 and is SKIPPED, not reverted: the
    ///         cumulative resolution makes a stale claim worthless without any
    ///         chain state stored on-chain to detect it.
    function test_redeem_payWord_supersededChainPaysZeroAndIsSkipped() public {
        bytes32 id = _open();
        bytes32 rootA = _chainRoot(SEED);
        bytes32 rootB = _chainRoot(keccak256("decdn/test/payword/seed2"));
        uint8 reached = 4;
        uint64 folded = 5000 + uint64(reached) * CHUNK_PRICE;

        vm.startPrank(provider);
        _redeemChained(id, _chained(folded, rootB, CHUNK_PRICE, rootB, 0), _cap(id, DEPOSIT, expiry));
        // The retired chain, presented afterwards at the frontier it reached.
        uint256 paid = _redeemChained(id, _chained(5000, rootA, CHUNK_PRICE, _preimage(SEED, reached), reached), "");
        vm.stopPrank();

        assertEq(paid, 0, "a superseded chain pays nothing");
        uint64 wAmount = pool.getWatermark(id, signer, provider);
        assertEq(wAmount, folded, "and moves the watermark nowhere");
    }

    /// @notice A claim past `uint64` neither wraps nor blocks its lane: it pays
    ///         what the cap allows, like any claim above the cap.
    function test_redeem_payWord_claimPastUint64PaysUpToTheCap() public {
        bytes32 id = _open();
        bytes32 root = _chainRoot(SEED);
        uint64 huge = type(uint64).max;
        bytes memory cap = _cap(id, SPENDING_CAP, expiry);
        vm.prank(provider);
        uint256 paid = _redeemChained(id, _chained(huge, root, huge, _preimage(SEED, 1), 1), cap);
        assertEq(paid, SPENDING_CAP);
        assertEq(pool.getWatermark(id, signer, provider), SPENDING_CAP);
    }

    /// @notice A bad preimage on ONE lane skips that lane alone, and the rest
    ///         of the batch pays. The bad lane is reported in
    ///         `ClaimsRejected`, where a zero-paying lane is skipped silently:
    ///         a mismatched hash is caller error the node can fix locally,
    ///         while a drained pool is transient state it should retry through.
    function test_redeemMany_payWord_badPreimageLaneIsSkippedAndTheRestPay() public {
        bytes32 id = _open();
        bytes32 root = _chainRoot(SEED);

        PaymentPoolBase.LaneVoucher[] memory v = new PaymentPoolBase.LaneVoucher[](2);
        v[0] = _laneOf(1000, _voucher(id, 1000));
        v[1] = _laneOfChained(
            2000,
            _signVoucherChained(address(pool), id, provider, 2000, root, CHUNK_PRICE, SIGNER_PK),
            _preimage(keccak256("other"), 2),
            CHUNK_PRICE,
            2
        );

        vm.prank(provider);
        _expectRejected(address(pool), provider, id, 1, PaymentPoolBase.RejectReason.InvalidVoucherSignature);
        uint256 paid = pool.redeemMany(_batch(id, _capsOf(_cap(id, DEPOSIT, expiry)), v));
        assertEq(paid, 1000, "the healthy lane pays");
        uint64 wAmount = pool.getWatermark(id, signer, provider);
        assertEq(wAmount, 1000, "the rejected lane advanced nothing past the healthy one");
    }

    /// @notice The chain adds no storage. `claim` and `preimage` are calldata
    ///         the contract resolves and discards. Only the paid watermark
    ///         persists, so a lane needs no anti-replay state of its own.
    function test_redeem_payWord_replayingTheSameProofPaysZero() public {
        bytes32 id = _open();
        bytes32 root = _chainRoot(SEED);
        bytes memory cap = _cap(id, DEPOSIT, expiry);

        vm.startPrank(provider);
        _redeemChained(id, _chained(5000, root, CHUNK_PRICE, _preimage(SEED, 3), 3), cap);
        uint256 again = _redeemChained(id, _chained(5000, root, CHUNK_PRICE, _preimage(SEED, 3), 3), "");
        vm.stopPrank();

        assertEq(again, 0, "re-presenting a fully-paid claim pays nothing");
    }

    /// @notice Presenting a DEEPER preimage on the same anchor collects only
    ///         the difference — the frontier advances, and the money already
    ///         paid is not paid twice.
    function test_redeem_payWord_deeperPreimageCollectsOnlyTheDifference() public {
        bytes32 id = _open();
        bytes32 root = _chainRoot(SEED);
        bytes memory cap = _cap(id, DEPOSIT, expiry);

        vm.startPrank(provider);
        _redeemChained(id, _chained(5000, root, CHUNK_PRICE, _preimage(SEED, 3), 3), cap);
        uint256 delta = _redeemChained(id, _chained(5000, root, CHUNK_PRICE, _preimage(SEED, 7), 7), "");
        vm.stopPrank();

        assertEq(delta, 4 * CHUNK_PRICE, "only the four chunks past the paid frontier");
        uint64 wAmount = pool.getWatermark(id, signer, provider);
        assertEq(wAmount, 5000 + 7 * CHUNK_PRICE, "the lane sits at the deeper frontier");
    }

    // -----------------------------------------------------------------
    // redeemMany — register-batch then redeem-batch (ADR 003 § Redemption and Close)
    // -----------------------------------------------------------------

    /// @notice Any caller is a payee for the vouchers addressed to it: the pool
    ///         reads no bond. A capability holder that signs a voucher to its
    ///         own address draws its share and accrues the rest as a fee.
    function test_redeemMany_paysAnyCallerItsOwnVoucher() public {
        bytes32 id = _open();
        address self = address(0x5E1F);
        Sig memory sig = _signVoucherFor(address(pool), id, self, 300e6, SIGNER_PK);
        vm.prank(self);
        uint256 paid = _redeemOne(id, 300e6, sig, _cap(id, SPENDING_CAP, expiry));
        assertEq(paid, 300e6);
        assertEq(usdc.balanceOf(self), _share(300e6), "operator share paid to the caller");
        assertEq(pool.unsweptFees(), 300e6 - _share(300e6), "protocol share accrued");
    }

    function test_redeemMany_registersCapabilitiesThenRedeemsVouchers() public {
        bytes32 id = _open();
        address provider2 = address(0xCAFE);

        PaymentPoolBase.CapabilityReg[] memory caps = new PaymentPoolBase.CapabilityReg[](1);
        caps[0] = _reg({
            spendingCap: SPENDING_CAP,
            expiry: expiry,
            ownerSig: _signCapabilityFor(address(pool), id, signer, SPENDING_CAP, expiry, OWNER_PK)
        });

        PaymentPoolBase.LaneVoucher[] memory vouchers1 = new PaymentPoolBase.LaneVoucher[](1);
        vouchers1[0] = _laneOf(200e6, _voucher(id, 200e6));

        vm.prank(provider);
        uint256 totalPaid1 = pool.redeemMany(_batch(id, caps, vouchers1));
        assertEq(totalPaid1, 200e6, "capability registers signer; voucher pays in the same call");

        // A second call from the other provider, empty `capabilities` since
        // `signer` is already registered, pays its own lane.
        PaymentPoolBase.CapabilityReg[] memory noCaps = new PaymentPoolBase.CapabilityReg[](0);
        PaymentPoolBase.LaneVoucher[] memory vouchers2 = new PaymentPoolBase.LaneVoucher[](1);
        vouchers2[0] = _laneOf(150e6, _signVoucherFor(address(pool), id, provider2, 150e6, SIGNER_PK));

        vm.prank(provider2);
        uint256 totalPaid2 = pool.redeemMany(_batch(id, noCaps, vouchers2));
        assertEq(totalPaid2, 150e6);
        assertEq(totalPaid1 + totalPaid2, 350e6, "totalPaid sums across the two lanes");
    }

    function test_redeemMany_redeemsWithEmptyCapabilitiesWhenAlreadyRegistered() public {
        bytes32 id = _open();
        // A prior single `redeem` registers `signer`.
        vm.prank(provider);
        _redeemOne(id, 200e6, _voucher(id, 200e6), _cap(id, SPENDING_CAP, expiry));

        PaymentPoolBase.CapabilityReg[] memory noCaps = new PaymentPoolBase.CapabilityReg[](0);
        PaymentPoolBase.LaneVoucher[] memory vouchers = new PaymentPoolBase.LaneVoucher[](1);
        vouchers[0] = _laneOf(300e6, _voucher(id, 300e6));

        vm.prank(provider);
        uint256 totalPaid = pool.redeemMany(_batch(id, noCaps, vouchers));
        assertEq(totalPaid, 100e6, "empty capabilities still redeems an already-registered signer");
    }

    function test_redeemMany_skipsUncoveredSignerVoucher() public {
        bytes32 id = _open();
        // `signer` is registered and funded via a normal `redeem`.
        vm.prank(provider);
        _redeemOne(id, 200e6, _voucher(id, 200e6), _cap(id, SPENDING_CAP, expiry));

        // The stranger's key is never registered and brings no capability, so
        // its well-signed voucher is rejected.
        PaymentPoolBase.CapabilityReg[] memory noCaps = new PaymentPoolBase.CapabilityReg[](0);
        PaymentPoolBase.LaneVoucher[] memory vouchers = new PaymentPoolBase.LaneVoucher[](2);
        vouchers[0] = _laneOf(100e6, _signVoucherFor(address(pool), id, provider, 100e6, STRANGER_PK));
        vouchers[1] = _laneOf(300e6, _voucher(id, 300e6));

        vm.prank(provider);
        uint256 totalPaid = pool.redeemMany(_batch(id, noCaps, vouchers));
        assertEq(totalPaid, 100e6, "uncovered-signer voucher skips; the covered voucher still pays");
    }

    function test_redeemMany_skipsEmptyLane_doesNotRevert() public {
        bytes32 id = _open();
        // Register + pay once via a single `redeem` so a later replay of the
        // same cumulative is stale (transient-empty, not structural).
        vm.prank(provider);
        _redeemOne(id, 200e6, _voucher(id, 200e6), _cap(id, SPENDING_CAP, expiry));

        uint256 signer2Pk = 0xBEEF2;
        address signer2 = vm.addr(signer2Pk);

        PaymentPoolBase.CapabilityReg[] memory caps = new PaymentPoolBase.CapabilityReg[](1);
        caps[0] = _reg({
            spendingCap: SPENDING_CAP,
            expiry: expiry,
            ownerSig: _signCapabilityFor(address(pool), id, signer2, SPENDING_CAP, expiry, OWNER_PK)
        });

        PaymentPoolBase.LaneVoucher[] memory vouchers = new PaymentPoolBase.LaneVoucher[](2);
        // Stale replay of the already-paid cumulative: pays 0, skipped.
        vouchers[1] = _laneOf(200e6, _voucher(id, 200e6));
        // The voucher its capability registers comes first, and pays.
        vouchers[0] = _laneOf(100e6, _signVoucherFor(address(pool), id, provider, 100e6, signer2Pk));

        vm.prank(provider);
        uint256 totalPaid = pool.redeemMany(_batch(id, caps, vouchers));
        assertEq(totalPaid, 100e6, "stale lane skipped without reverting; the fresh signer's voucher still pays");
    }

    function test_redeemMany_rejectsBadVoucherSignature() public {
        bytes32 id = _open();
        vm.prank(provider);
        _redeemOne(id, 200e6, _voucher(id, 200e6), _cap(id, SPENDING_CAP, expiry));

        PaymentPoolBase.CapabilityReg[] memory noCaps = new PaymentPoolBase.CapabilityReg[](0);
        PaymentPoolBase.LaneVoucher[] memory vouchers = new PaymentPoolBase.LaneVoucher[](1);
        // The signature is over a different amount than the entry presents.
        vouchers[0] = _laneOf(300e6, _voucher(id, 299e6));

        vm.prank(provider);
        _expectRejected(address(pool), provider, id, 0, PaymentPoolBase.RejectReason.InvalidVoucherSignature);
        uint256 paid = pool.redeemMany(_batch(id, noCaps, vouchers));
        assertEq(paid, 0);
        uint64 wAmount = pool.getWatermark(id, signer, provider);
        assertEq(wAmount, 200e6, "the lane holds its earlier watermark");
    }

    /// A batch is redeemed for `msg.sender`, and every voucher's signature is
    /// checked against that payee. A node cannot present a batch of another
    /// node's vouchers: each one recovers the wrong signer.
    function test_redeemMany_rejectsWhenCallerIsNotTheVouchersPayee() public {
        bytes32 id = _open();
        vm.prank(provider);
        _redeemOne(id, 200e6, _voucher(id, 200e6), _cap(id, SPENDING_CAP, expiry));

        PaymentPoolBase.CapabilityReg[] memory noCaps = new PaymentPoolBase.CapabilityReg[](0);
        PaymentPoolBase.LaneVoucher[] memory vouchers = new PaymentPoolBase.LaneVoucher[](1);
        vouchers[0] = _laneOf(300e6, _voucher(id, 300e6));

        // The voucher is signed for `provider`, not for this caller.
        vm.prank(stranger);
        _expectRejected(address(pool), stranger, id, 0, PaymentPoolBase.RejectReason.InvalidVoucherSignature);
        uint256 paid = pool.redeemMany(_batch(id, noCaps, vouchers));
        assertEq(paid, 0);
    }

    function test_redeemMany_rejectsBadCapabilityOwnerSig() public {
        bytes32 id = _open();

        PaymentPoolBase.CapabilityReg[] memory caps = new PaymentPoolBase.CapabilityReg[](1);
        caps[0] = _reg({
            spendingCap: SPENDING_CAP,
            expiry: expiry,
            // Signed over a different cap than advertised → recovery misses the owner.
            ownerSig: _signCapabilityFor(address(pool), id, signer, 999e6, expiry, OWNER_PK)
        });
        PaymentPoolBase.LaneVoucher[] memory vouchers = _emptyVouchers(id, provider, 1);

        vm.prank(provider);
        _expectRejected(address(pool), provider, id, 0, PaymentPoolBase.RejectReason.InvalidCapabilitySignature);
        pool.redeemMany(_batch(id, caps, vouchers));
        (uint64 cap,,) = _authorized(id, signer);
        assertEq(cap, 0, "nothing registers");
    }

    /// @dev `count` vouchers of `signer` for nothing at `payee`: a call that
    ///      carries them registers capabilities and pays zero.
    function _emptyVouchers(bytes32 id, address payee, uint256 count)
        internal
        view
        returns (PaymentPoolBase.LaneVoucher[] memory vouchers)
    {
        vouchers = new PaymentPoolBase.LaneVoucher[](count);
        for (uint256 i = 0; i < count; i++) {
            vouchers[i] = _laneOf(0, _signVoucherFor(address(pool), id, payee, 0, SIGNER_PK));
        }
    }

    /// @dev Land `caps`, all for `signer`, in one call from `payee` that pays
    ///      nothing.
    function _register(bytes32 id, address payee, PaymentPoolBase.CapabilityReg[] memory caps) internal {
        PaymentPoolBase.LaneVoucher[] memory vouchers = _emptyVouchers(id, payee, caps.length);
        vm.prank(payee);
        assertEq(pool.redeemMany(_batch(id, caps, vouchers)), 0, "an empty voucher pays nothing");
    }

    /// A capability past the last voucher has no signer to register.
    function test_redeemMany_capabilityWithoutAVoucherIsIgnored() public {
        bytes32 id = _open();
        PaymentPoolBase.CapabilityReg[] memory caps = new PaymentPoolBase.CapabilityReg[](1);
        caps[0] = _capabilityReg(id, SPENDING_CAP, expiry);
        vm.prank(provider);
        assertEq(pool.redeemMany(_batch(id, caps, new PaymentPoolBase.LaneVoucher[](0))), 0);
        (uint64 cap,,) = _authorized(id, signer);
        assertEq(cap, 0);
    }

    function test_redeemMany_capabilityRaisingNeitherFieldIsANoOp() public {
        bytes32 id = _open();

        PaymentPoolBase.CapabilityReg[] memory caps = new PaymentPoolBase.CapabilityReg[](2);
        caps[0] = _capabilityReg(id, SPENDING_CAP, expiry);
        // A second entry for the same signer with lower terms and a signature
        // that would fail if verified. It raises neither field, so it is never
        // evaluated.
        caps[1] = _reg({ spendingCap: 1, expiry: 1, ownerSig: hex"00" });
        _register(id, provider, caps);

        (uint64 cap, uint64 exp,) = _authorized(id, signer);
        assertEq(cap, SPENDING_CAP, "lower terms leave the cap");
        assertEq(uint256(exp), uint256(expiry), "lower terms leave the expiry");
    }

    /// Someone lands a narrow capability first; a provider that holds a wider
    /// one for the same signer lands it with its redemption and is paid in full
    /// under the wider terms (#2839).
    function test_redeemMany_widerCapabilityRaisesANarrowRegistration() public {
        bytes32 id = _open();

        PaymentPoolBase.CapabilityReg[] memory narrow = new PaymentPoolBase.CapabilityReg[](1);
        narrow[0] = _capabilityReg(id, 1, uint64(block.timestamp + 60));
        _register(id, stranger, narrow);

        PaymentPoolBase.CapabilityReg[] memory wide = new PaymentPoolBase.CapabilityReg[](1);
        wide[0] = _capabilityReg(id, SPENDING_CAP, expiry);
        PaymentPoolBase.LaneVoucher[] memory vouchers = new PaymentPoolBase.LaneVoucher[](1);
        vouchers[0] = _laneOf(100e6, _voucher(id, 100e6));
        vm.prank(provider);
        uint256 paid = pool.redeemMany(_batch(id, wide, vouchers));

        assertEq(paid, 100e6, "the wider capability pays in full");
        (uint64 cap, uint64 exp,) = _authorized(id, signer);
        assertEq(cap, SPENDING_CAP);
        assertEq(uint256(exp), uint256(expiry));
    }

    /// Two capabilities that each win one field merge to the larger value of
    /// each, in either landing order.
    function test_redeemMany_crossedCapabilitiesMergeToTheMaxOfEachField() public {
        bytes32 id = _open();
        uint64 shortExpiry = uint64(block.timestamp + 60);

        PaymentPoolBase.CapabilityReg[] memory caps = new PaymentPoolBase.CapabilityReg[](2);
        caps[0] = _capabilityReg(id, 1, expiry);
        caps[1] = _capabilityReg(id, SPENDING_CAP, shortExpiry);
        _register(id, provider, caps);

        (uint64 cap, uint64 exp,) = _authorized(id, signer);
        assertEq(cap, SPENDING_CAP, "cap takes the larger value");
        assertEq(uint256(exp), uint256(expiry), "expiry takes the later value");
    }

    /// A capability whose expiry is already past raises nothing, even a cap.
    function test_redeemMany_expiredCapabilityRaisesNothing() public {
        bytes32 id = _open();

        PaymentPoolBase.CapabilityReg[] memory first = new PaymentPoolBase.CapabilityReg[](1);
        first[0] = _capabilityReg(id, 1, expiry);
        _register(id, provider, first);

        uint64 past = uint64(block.timestamp);
        PaymentPoolBase.CapabilityReg[] memory expired = new PaymentPoolBase.CapabilityReg[](1);
        expired[0] = _capabilityReg(id, SPENDING_CAP, past);
        _register(id, provider, expired);

        (uint64 cap,,) = _authorized(id, signer);
        assertEq(cap, 1, "an expired capability leaves the cap");
    }

    /// A capability that raises a field is verified, so a bad owner signature
    /// on a raise is rejected against an existing registration too, and the
    /// registration holds.
    function test_redeemMany_raiseWithBadOwnerSigIsRejected() public {
        bytes32 id = _open();

        PaymentPoolBase.CapabilityReg[] memory first = new PaymentPoolBase.CapabilityReg[](1);
        first[0] = _capabilityReg(id, 1, expiry);
        _register(id, provider, first);

        PaymentPoolBase.CapabilityReg[] memory raise = new PaymentPoolBase.CapabilityReg[](1);
        raise[0] = _reg({
            spendingCap: SPENDING_CAP,
            expiry: expiry,
            ownerSig: _signCapabilityFor(address(pool), id, signer, 1, expiry, OWNER_PK)
        });
        PaymentPoolBase.LaneVoucher[] memory vouchers = new PaymentPoolBase.LaneVoucher[](1);
        vouchers[0] = _laneOf(100e6, _voucher(id, 100e6));
        vm.prank(provider);
        _expectRejected(address(pool), provider, id, 0, PaymentPoolBase.RejectReason.InvalidCapabilitySignature);
        uint256 paid = pool.redeemMany(_batch(id, raise, vouchers));
        assertEq(paid, 1, "the voucher still pays under the registered terms");
        (uint64 cap,,) = _authorized(id, signer);
        assertEq(cap, 1, "the registration holds its earlier cap");
    }

    function _capabilityReg(bytes32 id, uint64 spendingCap, uint64 capExpiry)
        internal
        view
        returns (PaymentPoolBase.CapabilityReg memory)
    {
        return _reg({
            spendingCap: spendingCap,
            expiry: capExpiry,
            ownerSig: _signCapabilityFor(address(pool), id, signer, spendingCap, capExpiry, OWNER_PK)
        });
    }

    function test_redeemMany_emitsOneEventCarryingEveryPaidLane() public {
        bytes32 id = _open();
        uint256 signer2Pk = 0xBEEF3;
        address signer2 = vm.addr(signer2Pk);

        PaymentPoolBase.CapabilityReg[] memory caps = new PaymentPoolBase.CapabilityReg[](2);
        caps[0] = _reg({
            spendingCap: SPENDING_CAP,
            expiry: expiry,
            ownerSig: _signCapabilityFor(address(pool), id, signer, SPENDING_CAP, expiry, OWNER_PK)
        });
        caps[1] = _reg({
            spendingCap: SPENDING_CAP,
            expiry: expiry,
            ownerSig: _signCapabilityFor(address(pool), id, signer2, SPENDING_CAP, expiry, OWNER_PK)
        });

        PaymentPoolBase.LaneVoucher[] memory vouchers = new PaymentPoolBase.LaneVoucher[](2);
        vouchers[0] = _laneOf(100e6, _voucher(id, 100e6));
        vouchers[1] = _laneOf(150e6, _signVoucherFor(address(pool), id, provider, 150e6, signer2Pk));

        uint256[] memory expected = new uint256[](2);
        expected[0] = _entry(signer, 100e6);
        expected[1] = _entry(signer2, 150e6);

        vm.prank(provider);
        vm.expectEmit(true, true, true, true, address(pool));
        emit PoolRedeemed(id, provider, expected);
        uint256 totalPaid = pool.redeemMany(_batch(id, caps, vouchers));
        assertEq(totalPaid, 250e6, "one event carries an entry per paid lane; totalPaid sums both");
    }

    /// The pool's remaining deposit is read ONCE per group and drawn down in a
    /// local, so a second voucher on the same pool is bounded by what the first
    /// already took. Without that threading each voucher would re-read a
    /// `totalRedeemed` the group has not written yet, and the two would both be
    /// bounded by the full remaining balance — letting a batch overdraw the pool.
    function test_redeemMany_secondVoucherOnAPoolSeesTheFirstsDraw() public {
        bytes32 id = _open(); // DEPOSIT = 1000e6
        uint256 signer2Pk = 0xD12E57;
        address signer2 = vm.addr(signer2Pk);

        PaymentPoolBase.CapabilityReg[] memory caps = new PaymentPoolBase.CapabilityReg[](2);
        caps[0] = _reg({
            spendingCap: DEPOSIT,
            expiry: expiry,
            ownerSig: _signCapabilityFor(address(pool), id, signer, DEPOSIT, expiry, OWNER_PK)
        });
        caps[1] = _reg({
            spendingCap: DEPOSIT,
            expiry: expiry,
            ownerSig: _signCapabilityFor(address(pool), id, signer2, DEPOSIT, expiry, OWNER_PK)
        });

        // Two vouchers wanting 800e6 each against a 1000e6 pool. The first must
        // take its full 800e6; the second must be clamped to the 200e6 left.
        PaymentPoolBase.LaneVoucher[] memory vouchers = new PaymentPoolBase.LaneVoucher[](2);
        vouchers[0] = _laneOf(800e6, _voucher(id, 800e6));
        vouchers[1] = _laneOf(800e6, _signVoucherFor(address(pool), id, provider, 800e6, signer2Pk));

        vm.prank(provider);
        uint256 totalPaid = pool.redeemMany(_batch(id, caps, vouchers));

        assertEq(totalPaid, DEPOSIT, "the batch draws the deposit and not one unit more");
        assertEq(pool.getPool(id).totalRedeemed, DEPOSIT, "totalRedeemed lands in one write at the group's end");
        uint64 lane1 = pool.getWatermark(id, signer, provider);
        uint64 lane2 = pool.getWatermark(id, signer2, provider);
        assertEq(lane1, 800e6, "the first voucher takes its full draw");
        assertEq(lane2, 200e6, "the second is bounded by what is left, and stays retriable for the rest");
        assertEq(_settledTo(provider), DEPOSIT, "the payee is credited exactly the deposit");
        assertEq(usdc.balanceOf(address(pool)), DEPOSIT - _share(DEPOSIT), "the pool keeps only the fee");
    }

    /// Several pools in one call: each group gates and advances its own pool,
    /// and the whole call still pays the operator share in one transfer.
    function test_redeemMany_spansPoolsAndStillSettlesOnce() public {
        bytes32 idA = _open();
        bytes32 idB = _open();

        PaymentPoolBase.PoolBatch[] memory batches = new PaymentPoolBase.PoolBatch[](2);
        batches[0] = _soloGroup(idA, SIGNER_PK, 100e6);
        batches[1] = _soloGroup(idB, 0xB0015, 150e6);

        vm.recordLogs();
        vm.prank(provider);
        uint256 totalPaid = pool.redeemMany(batches);

        assertEq(totalPaid, 250e6);
        assertEq(pool.getPool(idA).totalRedeemed, 100e6, "each pool advances its own counter");
        assertEq(pool.getPool(idB).totalRedeemed, 150e6);
        assertEq(_transfersFrom(vm.getRecordedLogs(), address(pool)), 1, "two pools still pay out in one transfer");
        assertEq(usdc.balanceOf(provider), _share(250e6), "the operator share sums across pools");
        assertEq(pool.unsweptFees(), 250e6 - _share(250e6), "so does the fee");
    }

    /// @dev A one-signer group on `poolId`: the signer's registration plus its
    ///      single voucher. Factored out so a multi-pool test does not carry
    ///      every group's locals in one frame.
    function _soloGroup(bytes32 poolId, uint256 pk, uint64 amount)
        internal
        view
        returns (PaymentPoolBase.PoolBatch memory)
    {
        address s_ = vm.addr(pk);
        PaymentPoolBase.CapabilityReg[] memory caps = new PaymentPoolBase.CapabilityReg[](1);
        caps[0] = _reg({
            spendingCap: SPENDING_CAP,
            expiry: expiry,
            ownerSig: _signCapabilityFor(address(pool), poolId, s_, SPENDING_CAP, expiry, OWNER_PK)
        });
        PaymentPoolBase.LaneVoucher[] memory vouchers = new PaymentPoolBase.LaneVoucher[](1);
        vouchers[0] = _laneOf(amount, _signVoucherFor(address(pool), poolId, provider, amount, pk));
        return PaymentPoolBase.PoolBatch({ poolId: poolId, capabilities: caps, vouchers: vouchers });
    }

    /// A closed pool skips its own group only. The other groups in the call
    /// register and pay as if it were absent.
    function test_redeemMany_aClosedPoolSkipsOnlyItsGroup() public {
        bytes32 idA = _open();
        bytes32 idB = _open();

        vm.prank(owner);
        pool.closePool(idB);
        vm.warp(block.timestamp + DISPUTE_WINDOW);

        PaymentPoolBase.CapabilityReg[] memory capsA = new PaymentPoolBase.CapabilityReg[](1);
        capsA[0] = _reg({
            spendingCap: SPENDING_CAP,
            expiry: expiry,
            ownerSig: _signCapabilityFor(address(pool), idA, signer, SPENDING_CAP, expiry, OWNER_PK)
        });
        PaymentPoolBase.LaneVoucher[] memory vouchersA = new PaymentPoolBase.LaneVoucher[](1);
        vouchersA[0] = _laneOf(100e6, _voucher(idA, 100e6));

        PaymentPoolBase.PoolBatch[] memory batches = new PaymentPoolBase.PoolBatch[](2);
        batches[0] = PaymentPoolBase.PoolBatch({ poolId: idA, capabilities: capsA, vouchers: vouchersA });
        batches[1] = PaymentPoolBase.PoolBatch({
            poolId: idB,
            capabilities: new PaymentPoolBase.CapabilityReg[](0),
            vouchers: new PaymentPoolBase.LaneVoucher[](0)
        });

        vm.prank(provider);
        _expectRejected(address(pool), provider, idB, 0, PaymentPoolBase.RejectReason.PoolClosed);
        uint256 paid = pool.redeemMany(batches);

        assertEq(paid, 100e6, "the open pool's group pays");
        assertEq(pool.getPool(idA).totalRedeemed, 100e6);
        (uint64 cap,,) = _authorized(idA, signer);
        assertEq(cap, SPENDING_CAP, "and registers its signer");
        assertEq(pool.getPool(idB).totalRedeemed, 0, "the closed pool pays nothing");
    }

    /// Every rejection in a call lands in one `ClaimsRejected`, in input
    /// order, while every healthy claim in the same call pays.
    function test_redeemMany_reportsEveryRejectionInOneEvent() public {
        bytes32 idA = _open();
        bytes32 idB = _open();
        vm.prank(owner);
        pool.closePool(idB);
        vm.warp(block.timestamp + DISPUTE_WINDOW);

        uint256 signer2Pk = 0x5162;
        address signer2 = vm.addr(signer2Pk);

        PaymentPoolBase.CapabilityReg[] memory capsA = new PaymentPoolBase.CapabilityReg[](2);
        capsA[0] = _capabilityReg(idA, SPENDING_CAP, expiry);
        // signer2's capability is signed by a stranger.
        capsA[1] = _reg({
            spendingCap: SPENDING_CAP,
            expiry: expiry,
            ownerSig: _signCapabilityFor(address(pool), idA, signer2, SPENDING_CAP, expiry, STRANGER_PK)
        });
        PaymentPoolBase.LaneVoucher[] memory vouchersA = new PaymentPoolBase.LaneVoucher[](3);
        vouchersA[0] = _laneOf(50e6, _voucher(idA, 50e6));
        vouchersA[1] = _laneOf(40e6, _signVoucherFor(address(pool), idA, provider, 40e6, signer2Pk));
        // Signed over a different amount than presented.
        vouchersA[2] = _laneOf(100e6, _voucher(idA, 99e6));

        PaymentPoolBase.PoolBatch[] memory batches = new PaymentPoolBase.PoolBatch[](2);
        batches[0] = PaymentPoolBase.PoolBatch({ poolId: idB, capabilities: capsA, vouchers: vouchersA });
        batches[1] = PaymentPoolBase.PoolBatch({ poolId: idA, capabilities: capsA, vouchers: vouchersA });

        PaymentPoolBase.Rejected[] memory items = new PaymentPoolBase.Rejected[](3);
        items[0] = PaymentPoolBase.Rejected({ poolId: idB, index: 0, reason: PaymentPoolBase.RejectReason.PoolClosed });
        items[1] = PaymentPoolBase.Rejected({
            poolId: idA, index: 1, reason: PaymentPoolBase.RejectReason.InvalidCapabilitySignature
        });
        items[2] = PaymentPoolBase.Rejected({
            poolId: idA, index: 2, reason: PaymentPoolBase.RejectReason.InvalidVoucherSignature
        });

        vm.prank(provider);
        vm.expectEmit(true, true, true, true, address(pool));
        emit ClaimsRejected(provider, items);
        uint256 paid = pool.redeemMany(batches);
        assertEq(paid, 50e6, "the one healthy voucher pays");
    }

    /// A call with no rejection emits no `ClaimsRejected`.
    function test_redeemMany_cleanCallEmitsNoRejection() public {
        bytes32 id = _open();
        vm.recordLogs();
        vm.prank(provider);
        _redeemOne(id, 100e6, _voucher(id, 100e6), _cap(id, SPENDING_CAP, expiry));
        Vm.Log[] memory logs = vm.getRecordedLogs();
        for (uint256 i = 0; i < logs.length; i++) {
            assertTrue(logs[i].topics[0] != ClaimsRejected.selector, "no ClaimsRejected on a clean call");
        }
    }

    function test_redeemMany_settlesOnceForTheWholeBatch() public {
        bytes32 id = _open();
        uint256 signer2Pk = 0xBEEF4;
        address signer2 = vm.addr(signer2Pk);

        PaymentPoolBase.CapabilityReg[] memory caps = new PaymentPoolBase.CapabilityReg[](2);
        caps[0] = _reg({
            spendingCap: SPENDING_CAP,
            expiry: expiry,
            ownerSig: _signCapabilityFor(address(pool), id, signer, SPENDING_CAP, expiry, OWNER_PK)
        });
        caps[1] = _reg({
            spendingCap: SPENDING_CAP,
            expiry: expiry,
            ownerSig: _signCapabilityFor(address(pool), id, signer2, SPENDING_CAP, expiry, OWNER_PK)
        });

        PaymentPoolBase.LaneVoucher[] memory vouchers = new PaymentPoolBase.LaneVoucher[](2);
        vouchers[0] = _laneOf(100e6, _voucher(id, 100e6));
        vouchers[1] = _laneOf(150e6, _signVoucherFor(address(pool), id, provider, 150e6, signer2Pk));

        vm.recordLogs();
        vm.prank(provider);
        uint256 totalPaid = pool.redeemMany(_batch(id, caps, vouchers));

        assertEq(totalPaid, 250e6);
        assertEq(_transfersFrom(vm.getRecordedLogs(), address(pool)), 1, "two paid vouchers pay out in one transfer");
        assertEq(usdc.balanceOf(provider), _share(250e6), "the operator share of the batch total");
        assertEq(pool.unsweptFees(), 250e6 - _share(250e6), "the fee of the batch total");
    }

    /// A batch in which every voucher is transient-empty pays nothing: it
    /// moves no USDC and accrues no fee.
    function test_redeemMany_allEmptyBatchMovesNoUsdc() public {
        bytes32 id = _open();
        vm.prank(provider);
        _redeemOne(id, 200e6, _voucher(id, 200e6), _cap(id, SPENDING_CAP, expiry));
        uint256 balanceBefore = usdc.balanceOf(provider);
        uint256 feesBefore = pool.unsweptFees();

        // Stale replay of the already-paid cumulative: the only entry, pays 0.
        PaymentPoolBase.CapabilityReg[] memory noCaps = new PaymentPoolBase.CapabilityReg[](0);
        PaymentPoolBase.LaneVoucher[] memory vouchers = new PaymentPoolBase.LaneVoucher[](1);
        vouchers[0] = _laneOf(200e6, _voucher(id, 200e6));

        vm.recordLogs();
        vm.prank(provider);
        uint256 totalPaid = pool.redeemMany(_batch(id, noCaps, vouchers));

        assertEq(totalPaid, 0);
        assertEq(_transfersFrom(vm.getRecordedLogs(), address(pool)), 0, "an all-empty batch moves no USDC");
        assertEq(usdc.balanceOf(provider), balanceBefore);
        assertEq(pool.unsweptFees(), feesBefore, "and no fee");
    }

    function test_redeemMany_bothArraysEmptyReturnsZeroNoRevert() public {
        bytes32 id = _open();
        PaymentPoolBase.CapabilityReg[] memory noCaps = new PaymentPoolBase.CapabilityReg[](0);
        PaymentPoolBase.LaneVoucher[] memory noVouchers = new PaymentPoolBase.LaneVoucher[](0);

        vm.prank(provider);
        uint256 totalPaid = pool.redeemMany(_batch(id, noCaps, noVouchers));
        assertEq(totalPaid, 0, "nothing structurally wrong with an empty/empty batch");
    }

    /// An empty top-level array is the degenerate case one step further out:
    /// no pool is even named, so nothing is read and nothing settles.
    function test_redeemMany_noBatchesReturnsZeroNoRevert() public {
        vm.prank(provider);
        assertEq(pool.redeemMany(new PaymentPoolBase.PoolBatch[](0)), 0, "an empty call is a no-op");
    }

    // -----------------------------------------------------------------
    // redeemMany — marginal per-voucher gas (batch-size validation)
    // -----------------------------------------------------------------

    /// @dev Each benchmark lane's voucher advances its cumulative by this much.
    uint64 internal constant GAS_LANE_AMOUNT = 1e6;

    /// @dev The key of benchmark signer `i` in a batch of `count`.
    function _laneKey(uint256 count, uint256 i) internal pure returns (uint256) {
        return uint256(keccak256(abi.encode("gas lane", count))) + i;
    }

    /// @dev One capability per benchmark signer.
    function _laneCaps(bytes32 id, uint256 count) internal view returns (PaymentPoolBase.CapabilityReg[] memory caps) {
        caps = new PaymentPoolBase.CapabilityReg[](count);
        for (uint256 i = 0; i < count; i++) {
            address who = vm.addr(_laneKey(count, i));
            caps[i] = _reg({
                spendingCap: SPENDING_CAP,
                expiry: expiry,
                ownerSig: _signCapabilityFor(address(pool), id, who, SPENDING_CAP, expiry, OWNER_PK)
            });
        }
    }

    /// @dev Redeem one voucher at `payee` for each of `count` benchmark signers,
    ///      cumulative over `round` rounds, with their capabilities when
    ///      `register` is set. Returns the gas of the call.
    function _redeemRound(bytes32 id, address payee, uint256 count, uint64 round, bool register)
        internal
        returns (uint256 gasUsed)
    {
        uint64 amount = round * GAS_LANE_AMOUNT;
        PaymentPoolBase.LaneVoucher[] memory vouchers = new PaymentPoolBase.LaneVoucher[](count);
        for (uint256 i = 0; i < count; i++) {
            vouchers[i] = _laneOf(amount, _signVoucherFor(address(pool), id, payee, amount, _laneKey(count, i)));
        }
        PaymentPoolBase.PoolBatch[] memory batch = _batch(id, _laneCaps(id, register ? count : 0), vouchers);
        vm.prank(payee);
        uint256 totalPaid = pool.redeemMany(batch);
        gasUsed = vm.snapshotGasLastCall("PaymentPool", "redeemMany");
        assertEq(totalPaid, count * uint256(GAS_LANE_AMOUNT), "every lane must actually settle");
    }

    /// @dev The `test_redeemMany_gas_*` benchmarks pin per-lane gas against the
    ///      optimized `via_ir` build. `forge coverage` compiles with both off,
    ///      which inflates every measurement past the assertion tolerance. Under the coverage context the
    ///      benchmarks skip; the `redeemMany` path they exercise stays covered
    ///      by the functional tests. Callers `return` on a `true` result.
    function _skipGasBenchmarkUnderCoverage() internal returns (bool) {
        if (vm.isContext(VmSafe.ForgeContext.Coverage)) {
            vm.skip(true);
            return true;
        }
        return false;
    }

    /// @dev Gas of one more lane in a `redeemMany`: the difference between a
    ///      call with twice `REDEEM_MANY_GAS_BENCHMARK_N` lanes and one with
    ///      `REDEEM_MANY_GAS_BENCHMARK_N`, per lane. `redeemGas(count)` returns
    ///      the gas of one such call.
    ///
    ///      Every caller sets `isolate`, which runs each top-level call as its
    ///      own transaction. The figure is then what the chain charges for the
    ///      lane: every slot starts cold, whatever an earlier call touched, and
    ///      calldata counts. The one-lane call before the two measured ones
    ///      makes the provider's USDC balance and the fee total non-zero, so both
    ///      measured calls pay the same for them. Every lane redeems a SEALED
    ///      voucher (zero preimage, price and index), the claim a finalized
    ///      delivery leaves.
    function _marginalLaneGas(function(uint256) internal returns (uint256) redeemGas) internal returns (uint256) {
        redeemGas(1);
        uint256 small = redeemGas(REDEEM_MANY_GAS_BENCHMARK_N);
        uint256 large = redeemGas(2 * REDEEM_MANY_GAS_BENCHMARK_N);
        return (large - small) / REDEEM_MANY_GAS_BENCHMARK_N;
    }

    /// @dev Each of the four below runs on a fresh pool and returns the gas of
    ///      its last call.
    function _redeemFirstTimeLanes(uint256 count) internal returns (uint256) {
        return _redeemRound(_open(), provider, count, 1, true);
    }

    function _redeemReturningLanes(uint256 count) internal returns (uint256) {
        bytes32 id = _open();
        _redeemRound(id, provider, count, 1, true);
        return _redeemRound(id, provider, count, 2, false);
    }

    function _redeemLaterLanes(uint256 count) internal returns (uint256) {
        bytes32 id = _open();
        _redeemRound(id, provider, count, 1, true);
        return _redeemRound(id, address(0xCAFE), count, 1, false);
    }

    function _redeemReturningLaterLanes(uint256 count) internal returns (uint256) {
        bytes32 id = _open();
        _redeemRound(id, provider, count, 1, true);
        _redeemRound(id, address(0xCAFE), count, 1, false);
        return _redeemRound(id, address(0xCAFE), count, 2, false);
    }

    /// @notice A one-time payer: its capability registers in the call that
    ///         redeems its only voucher. Two signature checks and one new slot.
    ///         The dearest lane, so the figure that sizes
    ///         `DEFAULT_REDEEM_MAX_VOUCHERS_PER_TX` and the redemption floors
    ///         (`crates/common/src/config/mod.rs`).
    /// forge-config: default.isolate = true
    function test_redeemMany_gas_firstTimeLane() public {
        if (_skipGasBenchmarkUnderCoverage()) return;
        uint256 perLane = _marginalLaneGas(_redeemFirstTimeLanes);
        emit log_named_uint("redeemMany gas per first-time lane", perLane);
        assertApproxEqAbs(perLane, 36_132, 500, "per-lane gas drifted from the pinned figure");

        uint256 alone = _redeemFirstTimeLanes(1);
        emit log_named_uint("redeemMany gas, one first-time lane alone", alone);
        assertApproxEqAbs(alone, 94_342, 500, "lone-lane gas drifted from the pinned figure");
    }

    /// @notice The signer's first provider redeems again: one signature check
    ///         and one write to the signer's slot.
    /// forge-config: default.isolate = true
    function test_redeemMany_gas_returningLane() public {
        if (_skipGasBenchmarkUnderCoverage()) return;
        uint256 perLane = _marginalLaneGas(_redeemReturningLanes);
        emit log_named_uint("redeemMany gas per returning lane", perLane);
        assertApproxEqAbs(perLane, 13_213, 500, "per-lane gas drifted from the pinned figure");
    }

    /// @notice A signer that already paid another provider: one signature check,
    ///         one write to the signer's slot and one new lane slot.
    /// forge-config: default.isolate = true
    function test_redeemMany_gas_laterLane() public {
        if (_skipGasBenchmarkUnderCoverage()) return;
        uint256 perLane = _marginalLaneGas(_redeemLaterLanes);
        emit log_named_uint("redeemMany gas per later lane", perLane);
        assertApproxEqAbs(perLane, 35_854, 500, "per-lane gas drifted from the pinned figure");
    }

    /// @notice As `test_redeemMany_gas_laterLane`, on a lane that redeemed
    ///         before.
    /// forge-config: default.isolate = true
    function test_redeemMany_gas_returningLaterLane() public {
        if (_skipGasBenchmarkUnderCoverage()) return;
        uint256 perLane = _marginalLaneGas(_redeemReturningLaterLanes);
        emit log_named_uint("redeemMany gas per returning later lane", perLane);
        assertApproxEqAbs(perLane, 18_760, 500, "per-lane gas drifted from the pinned figure");
    }

    // -----------------------------------------------------------------
    // closePool
    // -----------------------------------------------------------------

    function test_closePool_onlyOwner() public {
        bytes32 id = _open();
        vm.prank(stranger);
        vm.expectRevert(PaymentPoolBase.NotPoolOwner.selector);
        pool.closePool(id);
    }

    function test_closePool_setsClosingAndDeadline() public {
        bytes32 id = _open();
        uint256 expectedDeadline = block.timestamp + DISPUTE_WINDOW;

        vm.expectEmit(true, true, false, true, address(pool));
        emit PoolCloseInitiated(id, owner, expectedDeadline);
        vm.prank(owner);
        pool.closePool(id);

        PaymentPoolBase.Pool memory p = pool.getPool(id);
        assertEq(uint256(p.status), uint256(PaymentPoolBase.Status.Closing));
        assertEq(uint256(p.disputeDeadline), expectedDeadline);
    }

    function test_closePool_revertsWhenNotOpen() public {
        bytes32 id = _open();
        vm.prank(owner);
        pool.closePool(id);

        vm.prank(owner);
        vm.expectRevert(PaymentPoolBase.PoolNotOpen.selector);
        pool.closePool(id);
    }

    function test_closePool_movesNoFunds() public {
        bytes32 id = _open();
        uint256 balBefore = usdc.balanceOf(address(pool));

        vm.prank(owner);
        pool.closePool(id);

        assertEq(usdc.balanceOf(address(pool)), balBefore, "closePool moves no funds");
        assertEq(pool.getPool(id).deposit, DEPOSIT, "deposit untouched");
    }

    // -----------------------------------------------------------------
    // reclaim
    // -----------------------------------------------------------------

    function test_reclaim_revertsBeforeDeadline() public {
        bytes32 id = _open();
        vm.prank(owner);
        pool.closePool(id);

        vm.expectRevert(PaymentPoolBase.GraceWindowActive.selector);
        pool.reclaim(id);
    }

    function test_reclaim_revertsWhenNotClosing() public {
        bytes32 id = _open();
        vm.expectRevert(PaymentPoolBase.PoolNotClosing.selector);
        pool.reclaim(id);
    }

    function test_reclaim_transfersRemainderAfterDeadline() public {
        bytes32 id = _open();

        vm.prank(provider);
        _redeemOne(id, 300e6, _voucher(id, 300e6), _cap(id, SPENDING_CAP, expiry));

        vm.prank(owner);
        pool.closePool(id);
        vm.warp(block.timestamp + DISPUTE_WINDOW);

        uint256 ownerBalBefore = usdc.balanceOf(owner);
        uint256 expectedRefund = DEPOSIT - 300e6;

        pool.reclaim(id);

        assertEq(usdc.balanceOf(owner), ownerBalBefore + expectedRefund);
        assertEq(
            usdc.balanceOf(address(pool)),
            pool.unsweptFees(),
            "the operator share left at redeem time; only the fee stays"
        );
    }

    function test_reclaim_callableByAnyoneRefundsOwner() public {
        bytes32 id = _open();
        vm.prank(owner);
        pool.closePool(id);
        vm.warp(block.timestamp + DISPUTE_WINDOW);

        uint256 ownerBalBefore = usdc.balanceOf(owner);
        vm.prank(stranger);
        pool.reclaim(id);

        assertEq(usdc.balanceOf(owner), ownerBalBefore + DEPOSIT);
    }

    function test_reclaim_setsClosed() public {
        bytes32 id = _open();
        vm.prank(owner);
        pool.closePool(id);
        vm.warp(block.timestamp + DISPUTE_WINDOW);

        pool.reclaim(id);

        assertEq(uint256(pool.getPool(id).status), uint256(PaymentPoolBase.Status.Closed));
    }

    function test_reclaim_leavesFeesUntouched() public {
        bytes32 id = _open();
        vm.prank(provider);
        _redeemOne(id, 300e6, _voucher(id, 300e6), _cap(id, SPENDING_CAP, expiry));
        uint256 feesBefore = pool.unsweptFees();

        vm.prank(owner);
        pool.closePool(id);
        vm.warp(block.timestamp + DISPUTE_WINDOW);
        pool.reclaim(id);

        assertEq(pool.unsweptFees(), feesBefore, "reclaim leaves the fee total");
        pool.sweep();
        assertEq(usdc.balanceOf(address(pool)), 0, "the fee still sweeps after reclaim");
    }

    function test_reclaim_emitsPoolReclaimed() public {
        bytes32 id = _open();
        vm.prank(owner);
        pool.closePool(id);
        vm.warp(block.timestamp + DISPUTE_WINDOW);

        vm.expectEmit(true, true, false, true, address(pool));
        emit PoolReclaimed(id, owner, DEPOSIT);
        pool.reclaim(id);
    }

    // -----------------------------------------------------------------
    // getPools
    // -----------------------------------------------------------------

    function test_getPools_emptyBeforeAnyOpen() public view {
        bytes32[] memory page = pool.getPools(owner, 0, 10);
        assertEq(page.length, 0);
    }

    function test_getPools_recomputesIdsFromNonce_paged() public {
        bytes32 id0 = _open();
        bytes32 id1 = _open();
        bytes32 id2 = _open();

        bytes32[] memory page = pool.getPools(owner, 0, 10);
        assertEq(page.length, 3);
        assertEq(page[0], id0);
        assertEq(page[1], id1);
        assertEq(page[2], id2);

        bytes32[] memory mid = pool.getPools(owner, 1, 1);
        assertEq(mid.length, 1);
        assertEq(mid[0], id1);
    }

    function test_getPools_paginationBoundaries() public {
        _open();
        _open();

        // offset >= len returns empty.
        assertEq(pool.getPools(owner, 2, 10).length, 0);
        assertEq(pool.getPools(owner, 5, 10).length, 0);

        // limit == 0 returns empty.
        assertEq(pool.getPools(owner, 0, 0).length, 0);

        // offset + limit clamped to len, no overflow with a huge limit.
        bytes32[] memory page = pool.getPools(owner, 0, type(uint256).max);
        assertEq(page.length, 2);

        // an owner who never opened a pool gets an empty page, not a revert.
        assertEq(pool.getPools(stranger, 0, 10).length, 0);
    }

    // -----------------------------------------------------------------
    // getAuthorization / getWatermark
    // -----------------------------------------------------------------

    function test_getAuthorization_returnsCapExpirySpent() public {
        bytes32 id = _open();
        vm.prank(provider);
        _redeemOne(id, 300e6, _voucher(id, 300e6), _cap(id, SPENDING_CAP, expiry));

        PaymentPoolBase.Authorization memory a = pool.getAuthorization(id, signer);
        assertEq(a.cap, SPENDING_CAP);
        assertEq(uint256(a.expiry), uint256(expiry));
        assertEq(a.spent, 300e6);
    }

    function test_getWatermark_returnsLane() public {
        bytes32 id = _open();
        vm.prank(provider);
        _redeemOne(id, 300e6, _voucher(id, 300e6), _cap(id, SPENDING_CAP, expiry));

        assertEq(pool.getWatermark(id, signer, provider), 300e6);
        assertEq(pool.getWatermark(id, signer, stranger), 0, "another provider's lane is its own");
    }

    function test_getAuthorizations_batchesRegisteredAndUnregistered() public {
        bytes32 id0 = _open();
        vm.prank(provider);
        _redeemOne(id0, 300e6, _voucher(id0, 300e6), _cap(id0, SPENDING_CAP, expiry));
        bytes32 id1 = _open(); // signer never registered here

        bytes32[] memory ids = new bytes32[](2);
        ids[0] = id0;
        ids[1] = id1;
        address[] memory signers = new address[](2);
        signers[0] = signer;
        signers[1] = signer;

        PaymentPoolBase.Authorization[] memory auths = pool.getAuthorizations(ids, signers);
        assertEq(auths.length, 2);
        // Registered lane: identical to the single-read view.
        assertEq(auths[0].cap, SPENDING_CAP);
        assertEq(uint256(auths[0].expiry), uint256(expiry));
        assertEq(auths[0].spent, 300e6);
        // Unregistered lane: zero cap (the redeemer's "attach a CapabilityReg" signal).
        assertEq(auths[1].cap, 0);
        assertEq(uint256(auths[1].expiry), 0);
        assertEq(auths[1].spent, 0);
        // Each entry equals the single-read view for the same pair.
        assertEq(auths[0].cap, pool.getAuthorization(id0, signer).cap);
        assertEq(auths[1].cap, pool.getAuthorization(id1, signer).cap);
    }

    function test_getAuthorizations_revertsOnLengthMismatch() public {
        bytes32[] memory ids = new bytes32[](2);
        address[] memory signers = new address[](1);
        vm.expectRevert(PaymentPoolBase.LengthMismatch.selector);
        pool.getAuthorizations(ids, signers);
    }

    function test_getPoolsByIds_matchesGetPoolInInputOrder() public {
        bytes32 open = _open();
        bytes32 closing = _open();
        vm.prank(owner);
        pool.closePool(closing);

        bytes32[] memory ids = new bytes32[](3);
        ids[0] = closing;
        ids[1] = keccak256("unknown pool");
        ids[2] = open;

        PaymentPoolBase.Pool[] memory records = pool.getPoolsByIds(ids);
        assertEq(records.length, 3);
        for (uint256 i = 0; i < ids.length; i++) {
            PaymentPoolBase.Pool memory single = pool.getPool(ids[i]);
            assertEq(records[i].owner, single.owner);
            assertEq(uint8(records[i].status), uint8(single.status));
            assertEq(uint256(records[i].disputeDeadline), uint256(single.disputeDeadline));
            assertEq(uint256(records[i].deposit), uint256(single.deposit));
            assertEq(uint256(records[i].totalRedeemed), uint256(single.totalRedeemed));
        }
        assertEq(records[0].owner, owner);
        assertEq(uint8(records[0].status), uint8(PaymentPoolBase.Status.Closing));
        // An unknown id reads as a zero record.
        assertEq(records[1].owner, address(0));
        assertEq(uint256(records[1].deposit), 0);
        assertEq(uint256(records[2].deposit), uint256(DEPOSIT));
    }

    function test_getPoolsByIds_fullSizeBatch() public {
        uint256 n = 512;
        bytes32 id = _open();
        bytes32[] memory ids = new bytes32[](n);
        for (uint256 i = 0; i < n; i++) {
            ids[i] = i % 2 == 0 ? id : bytes32(i);
        }

        PaymentPoolBase.Pool[] memory records = pool.getPoolsByIds(ids);
        assertEq(records.length, n);
    }

    function test_getPoolsByIds_emptyBatchReturnsEmpty() public view {
        bytes32[] memory ids = new bytes32[](0);
        assertEq(pool.getPoolsByIds(ids).length, 0);
    }

    function test_getWatermarks_batchesRedeemedAndUntouchedLanes() public {
        bytes32 id0 = _open();
        address provider2 = address(0xCAFE);
        vm.prank(provider);
        _redeemOne(id0, 300e6, _voucher(id0, 300e6), _cap(id0, SPENDING_CAP, expiry));
        bytes32 id1 = _open(); // nothing redeemed here

        // Three triples: the redeemed lane, the same pool and signer under a
        // different provider, and an untouched pool.
        bytes32[] memory ids = new bytes32[](3);
        ids[0] = id0;
        ids[1] = id0;
        ids[2] = id1;
        // The signer axis must vary too: with an all-identical array a
        // `getWatermark(poolIds[i], signers[0], providers[i])` mis-index passes.
        address[] memory signers = new address[](3);
        signers[0] = signer;
        signers[1] = signer;
        signers[2] = address(0x519E);
        address[] memory providers = new address[](3);
        providers[0] = provider;
        providers[1] = provider2;
        providers[2] = provider;

        uint64[] memory paid = pool.getWatermarks(ids, signers, providers);
        assertEq(paid.length, 3);
        assertEq(paid[0], 300e6);
        // The provider axis is the one `getAuthorizations` cannot exercise: the
        // same (pool, signer) under another provider is a distinct, empty lane.
        assertEq(paid[1], 0);
        assertEq(paid[2], 0);
        // Each entry equals the single-read view for the same triple.
        for (uint256 i = 0; i < paid.length; i++) {
            assertEq(paid[i], pool.getWatermark(ids[i], signers[i], providers[i]));
        }
    }

    function test_getWatermarks_revertsOnLengthMismatch() public {
        bytes32[] memory ids = new bytes32[](2);
        address[] memory shortSigners = new address[](1);
        address[] memory providers = new address[](2);
        vm.expectRevert(PaymentPoolBase.LengthMismatch.selector);
        pool.getWatermarks(ids, shortSigners, providers);

        address[] memory signers = new address[](2);
        address[] memory shortProviders = new address[](1);
        vm.expectRevert(PaymentPoolBase.LengthMismatch.selector);
        pool.getWatermarks(ids, signers, shortProviders);
    }

    /// The Rust redeemer caps a batch at 512 triples and justifies that number
    /// with a gas figure. Nothing else measures it: the unit tests mock the
    /// transport and the e2e reads two triples. This pins the real cost of a
    /// full-size batch through the gas snapshot, so a change that makes the
    /// read too expensive for an `eth_call` shows up as a snapshot diff rather
    /// than as a silent fail-open in production.
    function test_getWatermarks_fullSizeBatch() public {
        uint256 n = 512;
        bytes32 id = _open();
        bytes32[] memory ids = new bytes32[](n);
        address[] memory signers = new address[](n);
        address[] memory providers = new address[](n);
        for (uint256 i = 0; i < n; i++) {
            ids[i] = id;
            signers[i] = signer;
            providers[i] = address(uint160(i + 1));
        }

        uint64[] memory paid = pool.getWatermarks(ids, signers, providers);
        assertEq(paid.length, n);
    }

    function test_getWatermarks_emptyBatchReturnsEmpty() public view {
        bytes32[] memory ids = new bytes32[](0);
        address[] memory signers = new address[](0);
        address[] memory providers = new address[](0);
        assertEq(pool.getWatermarks(ids, signers, providers).length, 0);
    }

    // -----------------------------------------------------------------
    // Pause (immutable pauser)
    // -----------------------------------------------------------------

    function test_unpause_onlyPauser() public {
        vm.prank(pauser);
        pool.pause();
        vm.prank(stranger);
        vm.expectRevert(PaymentPoolBase.NotPauser.selector);
        pool.unpause();

        vm.prank(pauser);
        pool.unpause();
        vm.prank(owner);
        pool.openPool(DEPOSIT);
    }
}

/// @notice Test-only subclass that forces a pool's `status` directly, so the
///         `Closed` gate is testable without running the grace window.
contract PaymentPoolHarness is PaymentPool {
    constructor(
        IERC20 usdc_,
        ITokenMessengerV2 tokenMessenger_,
        address sweepRecipient_,
        uint32 sweepDomain_,
        uint32 disputeWindow_,
        uint256 operatorBps_,
        uint64 minDeposit_,
        uint256 minSweep_,
        address pauser_
    )
        PaymentPool(
            usdc_,
            tokenMessenger_,
            sweepRecipient_,
            sweepDomain_,
            disputeWindow_,
            operatorBps_,
            minDeposit_,
            minSweep_,
            pauser_
        )
    { }

    function forceStatus(bytes32 poolId, Status s) external {
        pools[poolId].status = s;
    }
}

contract FeeOnTransferUSDC is ERC20 {
    uint256 public feeBps;

    constructor() ERC20("Fee USDC", "fUSDC") {
        _mint(msg.sender, 1_000_000_000e6);
    }

    function setFeeBps(uint256 feeBps_) external {
        require(feeBps_ <= 10_000, "fee > 100%");
        feeBps = feeBps_;
    }

    function decimals() public pure override returns (uint8) {
        return 6;
    }

    function _update(address from, address to, uint256 value) internal override {
        if (from == address(0) || to == address(0) || feeBps == 0) {
            super._update(from, to, value);
            return;
        }
        uint256 fee = value * feeBps / 10_000;
        super._update(from, to, value - fee);
        if (fee > 0) super._update(from, address(0), fee);
    }
}
