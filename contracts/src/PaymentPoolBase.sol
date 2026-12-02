// SPDX-License-Identifier: MIT
pragma solidity 0.8.28;

import { ReentrancyGuard } from "@openzeppelin/contracts/utils/ReentrancyGuard.sol";
import { SunsettingPausable } from "./SunsettingPausable.sol";
import { EIP712 } from "@openzeppelin/contracts/utils/cryptography/EIP712.sol";
import { ECDSA } from "@openzeppelin/contracts/utils/cryptography/ECDSA.sol";
import { SafeERC20 } from "@openzeppelin/contracts/token/ERC20/utils/SafeERC20.sol";
import { IERC20 } from "@openzeppelin/contracts/token/ERC20/IERC20.sol";
import { Math } from "@openzeppelin/contracts/utils/math/Math.sol";
import { SafeCast } from "@openzeppelin/contracts/utils/math/SafeCast.sol";

/// @dev Most operators one sweep carries, shared by the pool and the bridge
///      adapters. A full batch's CCTP burn body is 3364 bytes, under the
///      8192-byte `maxMessageBodySize` of the deployed V2 transmitters, and its
///      governance-chain receive stays a small fraction of a block (ADR 016 §
///      Bridge adapters).
uint256 constant SWEEP_BATCH_LIMIT = 32;

/// @title PaymentPoolBase
/// @notice The payment-chain pool shared by every bridge variant (ADR 003 §
///         PaymentPool, ADR 016 § Bridge adapters). One funded USDC pool backs
///         payments from many capped signers to many nodes. A redemption pays
///         `operatorBps` to the redeemer in the same transaction and accrues
///         the rest, with the paid-proportional served bytes, in `pending`.
///         `sweep` sends a batch of operators' `pending` to the governance
///         chain in one bridge transfer through the variant's bridge.
/// @dev    No governance, no roles, no setters: every parameter is a
///         constructor immutable. The pool reads no `OperatorRegistry` state. The
///         immutable `pauser` can block `openPool` and `topUp` until the
///         sunset; `redeemMany`, `sweep`, `closePool` and `reclaim` never
///         pause. A variant implements `_sweepFee` and `_sendSweep`.
abstract contract PaymentPoolBase is ReentrancyGuard, SunsettingPausable, EIP712 {
    using SafeERC20 for IERC20;
    using SafeCast for uint256;

    // -----------------------------------------------------------------
    // Pool status
    // -----------------------------------------------------------------

    /// @dev Lifecycle: `Open → Closing → Closed`. `Closed` is terminal. The
    ///      zero default (`Open`) is harmless since a never-opened pool has
    ///      `owner == address(0)` and every entry point gates on the caller
    ///      being the recorded owner.
    enum Status {
        Open,
        Closing,
        Closed
    }

    // -----------------------------------------------------------------
    // Constants
    // -----------------------------------------------------------------

    uint256 internal constant BPS_DENOMINATOR = 10_000;

    /// @dev The payment quantum: one chunk of delivery, in bytes (1 MiB). A
    ///      `PayWord` hash-chain tick pays for exactly this much (ADR 003 §
    ///      Chunk Cadence). A change here invalidates every signature made
    ///      against a live chain, so it is a protocol-version change.
    uint256 internal constant CHUNK_BYTES = 1_048_576;

    /// @notice Most operators one `sweep` carries (`SWEEP_BATCH_LIMIT`).
    uint256 public constant MAX_SWEEP_BATCH = SWEEP_BATCH_LIMIT;

    // -----------------------------------------------------------------
    // EIP-712 typing (ADR 003 § EIP-712 Voucher Signature)
    // -----------------------------------------------------------------

    /// @dev Signed by the pool owner or one of its issuers, verified once per
    ///      signer on first redemption. Names
    ///      no provider: a capability is valid at every node.
    bytes32 public constant CAPABILITY_TYPEHASH =
        keccak256("Capability(address signer,uint256 spendingCap,bytes32 poolId,uint64 expiry)");

    /// @dev Signer-signed, node-addressed. `signer` binds the voucher to the
    ///      authorized key; `provider` binds it to a single payee, so one
    ///      node cannot redeem another node's voucher.
    bytes32 public constant VOUCHER_TYPEHASH = keccak256(
        "Voucher(bytes32 poolId,address signer,address provider,uint256 amount,"
        "uint256 bytesDelivered,bytes32 chainRoot,uint256 chunkPrice)"
    );

    /// @notice The EIP-712 domain separator capabilities and vouchers are
    ///         signed against. It binds the chain id and this pool's address.
    // forge-lint: disable-next-line(screaming-snake-case-immutable)
    bytes32 public immutable DOMAIN_SEPARATOR;

    // -----------------------------------------------------------------
    // Immutables
    // -----------------------------------------------------------------

    /// @notice The settlement token (native 6-decimal USDC).
    // forge-lint: disable-next-line(screaming-snake-case-immutable)
    IERC20 public immutable usdc;

    /// @notice Grace window in seconds between `closePool` and `reclaim`. It
    ///         exceeds the chain's censorship window (ADR 003 § L2 sequencer
    ///         censorship). The `uint32` width keeps `closePool`'s deadline
    ///         from wrapping.
    // forge-lint: disable-next-line(screaming-snake-case-immutable)
    uint32 public immutable disputeWindow;

    /// @notice Share of each redemption paid to the redeemer in the same
    ///         transaction, in bps (6000 in the reference deployment).
    // forge-lint: disable-next-line(screaming-snake-case-immutable)
    uint256 public immutable operatorBps;

    /// @notice Smallest batch total `sweep` sends, in USDC base units. Each
    ///         sweep costs one receive on the governance chain, so the batch
    ///         total, not each operator's share, must cover it.
    // forge-lint: disable-next-line(screaming-snake-case-immutable)
    uint64 public immutable minSweep;

    /// @notice Minimum credited `openPool` deposit in USDC base units. `0`
    ///         leaves the Sybil floor dormant. `topUp` is exempt.
    // forge-lint: disable-next-line(screaming-snake-case-immutable)
    uint64 public immutable minDeposit;

    /// @notice The one address that may pause `openPool` and `topUp`.
    // forge-lint: disable-next-line(screaming-snake-case-immutable)
    address public immutable pauser;

    // -----------------------------------------------------------------
    // Storage
    // -----------------------------------------------------------------

    /// @notice Per-owner monotonic pool counter used in `poolId` derivation.
    mapping(address owner => uint256) public ownerPoolNonce;

    /// @dev Two slots. Every USDC field on this contract is `uint64`: 1.845e19
    ///      base units is about $18.4 trillion, far above USDC's supply.
    struct Pool {
        address owner;
        Status status;
        uint64 disputeDeadline;
        uint64 deposit;
        uint64 totalRedeemed;
    }

    /// @dev One slot. `spent <= cap` by construction.
    struct Authorization {
        uint64 cap;
        uint64 expiry;
        uint64 spent;
    }

    /// @dev One slot. Both fields are watermarks that only advance toward a
    ///      presented `uint64` cumulative.
    struct Lane {
        uint64 amount;
        uint64 bytesDelivered;
    }

    /// @dev One slot. The unswept protocol share of one operator and the
    ///      paid-proportional bytes that ride with it.
    struct Pending {
        uint192 servedBytes;
        uint64 usdc;
    }

    /// @notice One operator's entry in a sweep. The bridge payload is
    ///         `abi.encode(SweepShare[])`, in `sweep` input order.
    struct SweepShare {
        address operator;
        uint256 servedBytes;
        uint256 amount;
    }

    mapping(bytes32 poolId => Pool) internal pools;

    /// @notice Per-signer authorization, set once on the signer's first
    ///         redemption.
    mapping(bytes32 poolId => mapping(address signer => Authorization)) public authorized;

    /// @notice Per-`(pool, signer, provider)` redemption lane.
    mapping(bytes32 poolId => mapping(address signer => mapping(address provider => Lane))) public watermark;

    mapping(address operator => Pending) internal _pending;

    /// @notice The last second at which `issuer` may sign capabilities for
    ///         `poolId`: `type(uint64).max` while active, `0` if never set,
    ///         and `revokeIssuer`'s timestamp plus `disputeWindow` once revoked.
    mapping(bytes32 poolId => mapping(address issuer => uint64)) public issuerValidUntil;

    // -----------------------------------------------------------------
    // Events (ADR 003 § Events)
    // -----------------------------------------------------------------

    /// @notice A pool opened with `deposit` credited.
    event PoolOpened(bytes32 indexed poolId, address indexed owner, uint256 deposit);
    /// @notice A caller added `additionalDeposit` to an open pool.
    event PoolToppedUp(bytes32 indexed poolId, uint256 additionalDeposit, uint256 newDeposit);
    /// @notice The owner made `issuer` an active capability signer for `poolId`.
    event IssuerSet(bytes32 indexed poolId, address indexed issuer);
    /// @notice The owner revoked `issuer`. Its capabilities stay registrable
    ///         until `validUntil`.
    event IssuerRevoked(bytes32 indexed poolId, address indexed issuer, uint64 validUntil);

    /// @notice One lane's outcome inside a `PoolRedeemed`. `newPaidCumulative`
    ///         is the lane's cumulative paid amount after the advance, the
    ///         value a node writes to its paid watermark. `bytesPaid` is the
    ///         lane's paid-proportional served bytes.
    struct LaneSettled {
        address signer;
        uint64 newPaidCumulative;
        uint64 bytesPaid;
    }

    /// @notice A node cashed vouchers against one pool. Emitted once per pool
    ///         group with an entry per lane that paid. A node follows this
    ///         event, filtered on its own `provider`, as the single write path
    ///         for the paid side.
    event PoolRedeemed(bytes32 indexed poolId, address indexed provider, LaneSettled[] lanes);

    /// @notice Why `redeemMany` skipped a claim as caller error. A skipped
    ///         claim writes no state and pays nothing.
    enum RejectReason {
        /// The pool is closed, or past its grace window. Skips the whole group.
        PoolClosed,
        /// A capability signature recovers to neither the pool owner nor a key
        /// the owner ever made an issuer.
        InvalidCapabilitySignature,
        /// A voucher signature does not recover to its signer for this payee.
        InvalidVoucherSignature,
        /// A hash-chain preimage does not reach `chainRoot` in `chainIndex` steps.
        BadPreimage,
        /// The packed `chainMeter` word has a non-zero reserved byte.
        ChainMeterReservedNonZero,
        /// The chain-extended claim does not fit `uint64`.
        ClaimOverflow
    }

    /// @notice One claim inside a `ClaimsRejected`. `signer` is the capability
    ///         or voucher signer, and zero for `PoolClosed`.
    struct Rejected {
        bytes32 poolId;
        address signer;
        RejectReason reason;
    }

    /// @notice `redeemMany` skipped `items` as caller error. Emitted at most
    ///         once per call, with an entry per skipped capability, voucher or
    ///         closed pool group, in input order.
    event ClaimsRejected(address indexed provider, Rejected[] items);

    /// @notice The owner started the grace-window close on `poolId`.
    event PoolCloseInitiated(bytes32 indexed poolId, address indexed owner, uint256 disputeDeadline);

    /// @notice `reclaim` refunded `ownerRefund` and closed the pool.
    event PoolReclaimed(bytes32 indexed poolId, address indexed owner, uint256 ownerRefund);

    /// @notice `sweep` sent `amount` and `servedBytes` for `operator` to the
    ///         governance chain. Emitted once per operator in the batch.
    event Swept(address indexed operator, uint256 servedBytes, uint256 amount);

    /// @notice `sweep` handed one batch total `amount` to the bridge. `maxFee`
    ///         is the bridge fee the sweep allowed.
    event SweepSent(uint256 amount, uint256 maxFee);

    // -----------------------------------------------------------------
    // Errors
    // -----------------------------------------------------------------

    /// @notice A required constructor address is zero.
    error ZeroAddress();
    /// @notice `operatorBps` exceeds 10000.
    error OperatorBpsAboveWhole(uint256 operatorBps);
    /// @notice A deposit or top-up moved no USDC.
    error ZeroAmount();
    /// @dev The credited `openPool` deposit is below `minDeposit`.
    error BelowMinDeposit(uint256 received, uint256 minDeposit);
    /// @notice The pool is not `Open`.
    error PoolNotOpen();
    /// @notice The caller is not the pool owner.
    error NotPoolOwner();
    /// @notice `reclaim` on a pool that is not `Closing`.
    error PoolNotClosing();
    /// @notice `reclaim` before the grace window elapsed.
    error GraceWindowActive();
    /// @notice Batch view arrays differ in length.
    error LengthMismatch();
    /// @notice The batch total is below `minSweep`.
    error BelowMinSweep(uint256 total, uint256 minSweep);
    /// @notice A sweep batch is empty or longer than `MAX_SWEEP_BATCH`.
    error BadSweepBatch(uint256 length);
    /// @notice `pause` or `unpause` from an address other than `pauser`.
    error NotPauser();
    /// @notice `revokeIssuer` on a key that is not an active issuer.
    error IssuerNotActive();

    // -----------------------------------------------------------------
    // Constructor
    // -----------------------------------------------------------------

    /// @param usdc_          Native USDC on this chain.
    /// @param disputeWindow_ Grace window in seconds.
    /// @param operatorBps_   Same-transaction operator share (at most 10000).
    /// @param minSweep_      Smallest sweep batch total in USDC base units.
    /// @param minDeposit_    Minimum credited `openPool` deposit (`0` is dormant).
    /// @param pauser_        The address that may pause inflows.
    constructor(
        IERC20 usdc_,
        uint32 disputeWindow_,
        uint256 operatorBps_,
        uint64 minSweep_,
        uint64 minDeposit_,
        address pauser_
    ) EIP712("PaymentPool", "1") {
        if (address(usdc_) == address(0) || pauser_ == address(0)) revert ZeroAddress();
        if (operatorBps_ > BPS_DENOMINATOR) revert OperatorBpsAboveWhole(operatorBps_);
        usdc = usdc_;
        disputeWindow = disputeWindow_;
        operatorBps = operatorBps_;
        minSweep = minSweep_;
        minDeposit = minDeposit_;
        pauser = pauser_;
        DOMAIN_SEPARATOR = _domainSeparatorV4();
    }

    // -----------------------------------------------------------------
    // Pool lifecycle
    // -----------------------------------------------------------------

    /// @notice Open a USDC pool; transfers `deposit` in and derives
    ///         `poolId = keccak256(owner, ownerPoolNonce[owner])`. Names no
    ///         provider and no signer.
    // slither-disable-next-line reentrancy-no-eth
    function openPool(uint64 deposit) external nonReentrant whenNotPaused returns (bytes32 poolId) {
        if (deposit == 0) revert ZeroAmount();

        uint256 nonce = ownerPoolNonce[msg.sender];
        poolId = keccak256(abi.encodePacked(msg.sender, nonce));
        ownerPoolNonce[msg.sender] = nonce + 1;

        Pool storage p = pools[poolId];
        p.owner = msg.sender;
        p.status = Status.Open;

        // Credit the balance actually received, so a fee-on-transfer USDC
        // proxy cannot over-state this pool's share of the shared balance.
        // aderyn-ignore-next-line(reentrancy-state-change)
        uint256 balanceBefore = usdc.balanceOf(address(this));
        usdc.safeTransferFrom(msg.sender, address(this), deposit);
        // aderyn-ignore-next-line(reentrancy-state-change)
        uint256 received = usdc.balanceOf(address(this)) - balanceBefore;
        // slither-disable-next-line incorrect-equality
        if (received == 0) revert ZeroAmount();
        if (received < minDeposit) revert BelowMinDeposit(received, minDeposit);
        p.deposit = received.toUint64();

        emit PoolOpened(poolId, msg.sender, received);
    }

    /// @notice Add funds to an open pool. Open to any caller: a top-up only
    ///         adds to the deposit, and `reclaim` refunds the unspent rest to
    ///         the owner, so the caller can only give.
    // slither-disable-next-line reentrancy-no-eth
    function topUp(bytes32 poolId, uint64 additionalDeposit) external nonReentrant whenNotPaused {
        Pool storage p = pools[poolId];
        // A never-opened pool reads `Open` with a zero owner.
        if (p.status != Status.Open || p.owner == address(0)) revert PoolNotOpen();
        if (additionalDeposit == 0) revert ZeroAmount();

        // aderyn-ignore-next-line(reentrancy-state-change)
        uint256 balanceBefore = usdc.balanceOf(address(this));
        usdc.safeTransferFrom(msg.sender, address(this), additionalDeposit);
        // aderyn-ignore-next-line(reentrancy-state-change)
        uint256 received = usdc.balanceOf(address(this)) - balanceBefore;
        // slither-disable-next-line incorrect-equality
        if (received == 0) revert ZeroAmount();
        p.deposit += received.toUint64();

        emit PoolToppedUp(poolId, received, p.deposit);
    }

    /// @notice Owner-only: make `issuer` an active capability signer for
    ///         `poolId`. An issuer signs capabilities and nothing else. Also
    ///         re-activates a revoked issuer.
    function setIssuer(bytes32 poolId, address issuer) external {
        if (msg.sender != pools[poolId].owner) revert NotPoolOwner();
        if (issuer == address(0)) revert ZeroAddress();
        issuerValidUntil[poolId][issuer] = type(uint64).max;
        emit IssuerSet(poolId, issuer);
    }

    /// @notice Owner-only: revoke an active issuer. A capability it signed
    ///         stays registrable for `disputeWindow`, the window `closePool`
    ///         gives nodes, so a node that served against it can still redeem.
    function revokeIssuer(bytes32 poolId, address issuer) external {
        if (msg.sender != pools[poolId].owner) revert NotPoolOwner();
        if (issuerValidUntil[poolId][issuer] != type(uint64).max) revert IssuerNotActive();
        uint64 validUntil = uint64(block.timestamp + disputeWindow);
        issuerValidUntil[poolId][issuer] = validUntil;
        emit IssuerRevoked(poolId, issuer, validUntil);
    }

    /// @notice Owner-only: start the grace-window close on `poolId`. Moves no
    ///         funds; `redeemMany` stays callable until `disputeDeadline`.
    function closePool(bytes32 poolId) external {
        Pool storage p = pools[poolId];
        if (p.status != Status.Open) revert PoolNotOpen();
        if (msg.sender != p.owner) revert NotPoolOwner();

        p.status = Status.Closing;
        uint64 deadline = uint64(block.timestamp + disputeWindow);
        p.disputeDeadline = deadline;

        emit PoolCloseInitiated(poolId, p.owner, deadline);
    }

    /// @notice Callable by anyone once the grace window has elapsed:
    ///         transfers `deposit − totalRedeemed` to the owner and closes
    ///         the pool.
    // slither-disable-next-line reentrancy-no-eth
    function reclaim(bytes32 poolId) external nonReentrant {
        Pool storage p = pools[poolId];
        if (p.status != Status.Closing) revert PoolNotClosing();
        // forge-lint: disable-next-line(block-timestamp)
        if (block.timestamp < p.disputeDeadline) revert GraceWindowActive();

        uint64 ownerRefund = p.deposit - p.totalRedeemed;
        p.status = Status.Closed;

        if (ownerRefund != 0) usdc.safeTransfer(p.owner, ownerRefund);

        emit PoolReclaimed(poolId, p.owner, ownerRefund);
    }

    // -----------------------------------------------------------------
    // Redemption
    // -----------------------------------------------------------------

    /// @notice One signer registration inside a pool's batch.
    /// @dev    The signature is the EIP-2098 compact pair `(r, vs)`, which keeps
    ///         the struct static: 5 words, 160 calldata bytes per registration.
    struct CapabilityReg {
        address signer;
        uint64 spendingCap;
        uint64 expiry;
        bytes32 r;
        bytes32 vs;
    }

    /// @notice One lane's voucher inside a pool's batch. Names neither its
    ///         pool (the enclosing `PoolBatch` does) nor its payee: the voucher
    ///         is redeemed for `msg.sender`, which is also what the EIP-712
    ///         hash is rebuilt with.
    /// @dev    The signature is the EIP-2098 compact pair `(r, vs)`, which keeps
    ///         the struct static: 8 words, 256 calldata bytes per lane.
    ///         `chainMeter` packs `chunkPrice` (bytes 23..=30) and `chainIndex`
    ///         (the low byte); bytes 0..=22 are reserved and MUST be zero.
    struct LaneVoucher {
        address signer;
        uint64 cumulative;
        uint64 bytesDelivered;
        bytes32 r;
        bytes32 vs;
        bytes32 chainRoot;
        bytes32 preimage;
        uint256 chainMeter;
    }

    /// @notice Everything a node redeems against one pool.
    struct PoolBatch {
        bytes32 poolId;
        CapabilityReg[] capabilities;
        LaneVoucher[] vouchers;
    }

    /// @dev The rejections one `redeemMany` call collects. `items` stays
    ///      unallocated until the first rejection, which sizes it to
    ///      `capacity`: one entry per group, capability and voucher.
    struct RejectLog {
        Rejected[] items;
        uint256 count;
        uint256 capacity;
    }

    /// @notice The sole redemption entry point (ADR 003 § Batch redemption):
    ///         per pool, register every capability, then redeem every voucher.
    ///         Pays `operatorBps` of the total paid to `msg.sender` in the same
    ///         transaction and accrues the rest, with the paid-proportional
    ///         served bytes, in `pending[msg.sender]`. The pool clamps no bytes.
    /// @dev    A claim that is caller error is skipped with no state written
    ///         and reported in one `ClaimsRejected`: a closed pool skips its
    ///         group, a capability signed by neither the owner nor an issuer
    ///         skips that capability, and a bad
    ///         voucher signature or malformed chain skips its voucher. A
    ///         transient-empty voucher pays nothing and is not reported. One
    ///         bad claim never blocks the rest of the batch. Every lane advance
    ///         lands before the single transfer.
    function redeemMany(PoolBatch[] calldata batches) external nonReentrant returns (uint256 totalPaid) {
        uint256 totalBytes = 0;
        RejectLog memory log;
        for (uint256 b = 0; b < batches.length; b++) {
            log.capacity += 1 + batches[b].capabilities.length + batches[b].vouchers.length;
        }

        for (uint256 b = 0; b < batches.length; b++) {
            (uint64 poolPaid, uint256 poolBytes) = _redeemPool(batches[b], log);
            totalPaid += poolPaid;
            totalBytes += poolBytes;
        }

        uint256 rejectedCount = log.count;
        if (rejectedCount != 0) {
            Rejected[] memory items = log.items;
            // Shorten the array to the rejections logged; `rejectedCount` is
            // bounded by the allocated length.
            // solhint-disable-next-line no-inline-assembly
            assembly ("memory-safe") {
                mstore(items, rejectedCount)
            }
            emit ClaimsRejected(msg.sender, items);
        }

        if (totalPaid != 0) {
            uint256 operatorShare = (totalPaid * operatorBps) / BPS_DENOMINATOR;
            Pending storage pd = _pending[msg.sender];
            pd.usdc += (totalPaid - operatorShare).toUint64();
            pd.servedBytes += totalBytes.toUint192();
            if (operatorShare != 0) usdc.safeTransfer(msg.sender, operatorShare);
        }
    }

    // -----------------------------------------------------------------
    // Sweep
    // -----------------------------------------------------------------

    /// @notice Send each listed operator's pending protocol share and served
    ///         bytes to the governance chain in one bridge transfer.
    ///         Permissionless. Takes 1 to `MAX_SWEEP_BATCH` operators. Skips an
    ///         entry with no pending share, so a repeated entry or an operator
    ///         swept first by someone else never reverts the batch. Needs the
    ///         batch total to be non-zero and at least `minSweep`. Resets every
    ///         swept `pending` before the bridge call.
    function sweep(address[] calldata operators) external nonReentrant {
        uint256 n = operators.length;
        if (n == 0 || n > MAX_SWEEP_BATCH) revert BadSweepBatch(n);
        SweepShare[] memory found = new SweepShare[](n);
        uint256 k = 0;
        uint256 total = 0;
        for (uint256 i = 0; i < n; i++) {
            address operator = operators[i];
            Pending memory p = _pending[operator];
            // slither-disable-next-line incorrect-equality
            if (p.usdc == 0) continue;
            delete _pending[operator];
            found[k++] = SweepShare({ operator: operator, servedBytes: p.servedBytes, amount: p.usdc });
            total += p.usdc;
            emit Swept(operator, p.servedBytes, p.usdc);
        }
        if (total == 0 || total < minSweep) revert BelowMinSweep(total, minSweep);
        SweepShare[] memory shares = new SweepShare[](k);
        for (uint256 i = 0; i < k; i++) {
            shares[i] = found[i];
        }
        uint256 fee = _sweepFee(total);
        emit SweepSent(total, fee);
        _sendSweep(shares, total, fee);
    }

    /// @notice An operator's unswept protocol share and the served bytes that
    ///         ride with it.
    function pending(address operator) external view returns (uint256 servedBytes, uint256 usdcAmount) {
        Pending memory p = _pending[operator];
        return (p.servedBytes, p.usdc);
    }

    /// @dev The bridge fee a sweep of `amount` allows.
    function _sweepFee(uint256 amount) internal view virtual returns (uint256);

    /// @dev Hand `amount` USDC, the sum of `shares`, and the shares themselves
    ///      to the bridge.
    function _sendSweep(SweepShare[] memory shares, uint256 amount, uint256 fee) internal virtual;

    // -----------------------------------------------------------------
    // Views
    // -----------------------------------------------------------------

    /// @notice The pool record for `poolId`.
    function getPool(bytes32 poolId) external view returns (Pool memory) {
        return pools[poolId];
    }

    /// @notice One `pools[poolIds[i]]` read per id, in input order. An unknown
    ///         id reads as a zero record, as in `getPool`.
    function getPoolsByIds(bytes32[] calldata poolIds) external view returns (Pool[] memory records) {
        records = new Pool[](poolIds.length);
        for (uint256 i = 0; i < poolIds.length; i++) {
            records[i] = pools[poolIds[i]];
        }
    }

    /// @notice Whether `issuer` may sign capabilities for `poolId` now: an
    ///         active issuer, or a revoked one inside its `validUntil`.
    function isIssuer(bytes32 poolId, address issuer) external view returns (bool) {
        // forge-lint: disable-next-line(block-timestamp)
        return block.timestamp <= issuerValidUntil[poolId][issuer];
    }

    /// @notice One `issuerValidUntil[poolIds[i]][issuers[i]]` read per pair, in
    ///         input order. Reverts `LengthMismatch` when the arrays differ in
    ///         length.
    function getIssuers(bytes32[] calldata poolIds, address[] calldata issuers)
        external
        view
        returns (uint64[] memory validUntil)
    {
        if (poolIds.length != issuers.length) revert LengthMismatch();
        validUntil = new uint64[](poolIds.length);
        for (uint256 i = 0; i < poolIds.length; i++) {
            validUntil[i] = issuerValidUntil[poolIds[i]][issuers[i]];
        }
    }

    /// @notice The registration of `signer` on `poolId`.
    function getAuthorization(bytes32 poolId, address signer) external view returns (Authorization memory) {
        return authorized[poolId][signer];
    }

    /// @notice One `authorized[poolIds[i]][signers[i]]` read per pair, in input
    ///         order. Reverts `LengthMismatch` when the arrays differ in length.
    function getAuthorizations(bytes32[] calldata poolIds, address[] calldata signers)
        external
        view
        returns (Authorization[] memory auths)
    {
        if (poolIds.length != signers.length) revert LengthMismatch();
        auths = new Authorization[](poolIds.length);
        for (uint256 i = 0; i < poolIds.length; i++) {
            auths[i] = authorized[poolIds[i]][signers[i]];
        }
    }

    /// @notice The lane `(poolId, signer, provider)`.
    function getWatermark(bytes32 poolId, address signer, address provider) external view returns (Lane memory) {
        return watermark[poolId][signer][provider];
    }

    /// @notice One `watermark[poolIds[i]][signers[i]][providers[i]]` read per
    ///         triple, in input order. Reverts `LengthMismatch` when the arrays
    ///         differ in length.
    function getWatermarks(bytes32[] calldata poolIds, address[] calldata signers, address[] calldata providers)
        external
        view
        returns (Lane[] memory lanes)
    {
        if (poolIds.length != signers.length || poolIds.length != providers.length) revert LengthMismatch();
        lanes = new Lane[](poolIds.length);
        for (uint256 i = 0; i < poolIds.length; i++) {
            lanes[i] = watermark[poolIds[i]][signers[i]][providers[i]];
        }
    }

    /// @notice A page of the pool ids `owner` has opened, oldest first.
    /// @dev    Recomputed from `ownerPoolNonce`, never stored. Never forms
    ///         `offset + limit`, so `limit == type(uint256).max` clamps.
    function getPools(address owner, uint256 offset, uint256 limit) external view returns (bytes32[] memory page) {
        uint256 len = ownerPoolNonce[owner];
        if (offset >= len || limit == 0) {
            return new bytes32[](0);
        }
        uint256 left = len - offset;
        uint256 size = limit < left ? limit : left;
        page = new bytes32[](size);
        for (uint256 i = 0; i < size; i++) {
            page[i] = keccak256(abi.encodePacked(owner, offset + i));
        }
    }

    // -----------------------------------------------------------------
    // Pause control (immutable pauser)
    // -----------------------------------------------------------------

    /// @notice Block `openPool` and `topUp`. Reverts after the sunset.
    function pause() external {
        if (msg.sender != pauser) revert NotPauser();
        _requirePauseWindowOpen();
        _pause();
    }

    /// @notice Lift the pause.
    function unpause() external {
        if (msg.sender != pauser) revert NotPauser();
        _unpause();
    }

    // -----------------------------------------------------------------
    // Internal
    // -----------------------------------------------------------------

    /// @dev Redeem one pool group for `msg.sender`: gate the pool's status,
    ///      register every capability, then redeem every voucher. Returns the
    ///      group's paid total and paid-proportional bytes. A closed pool, or
    ///      one past its grace window, logs one `PoolClosed` rejection and
    ///      writes nothing.
    function _redeemPool(PoolBatch calldata batch, RejectLog memory log)
        internal
        returns (uint64 poolPaid, uint256 poolBytes)
    {
        bytes32 poolId = batch.poolId;
        Pool storage p = pools[poolId];

        if (
            p.status == Status.Closed
                // forge-lint: disable-next-line(block-timestamp)
                || (p.status == Status.Closing && block.timestamp >= p.disputeDeadline)
        ) {
            _logReject(log, poolId, address(0), RejectReason.PoolClosed);
            return (0, 0);
        }

        for (uint256 i = 0; i < batch.capabilities.length; i++) {
            _registerCapability(poolId, batch.capabilities[i], log);
        }

        uint64 remaining = p.deposit - p.totalRedeemed;
        LaneSettled[] memory settled = new LaneSettled[](batch.vouchers.length);
        uint256 settledCount = 0;

        for (uint256 i = 0; i < batch.vouchers.length; i++) {
            (uint64 paid, uint64 bytesPaid, uint64 newCumulative) =
                _applyVoucher(poolId, batch.vouchers[i], remaining - poolPaid, log);
            if (paid != 0) {
                settled[settledCount] = LaneSettled({
                    signer: batch.vouchers[i].signer, newPaidCumulative: newCumulative, bytesPaid: bytesPaid
                });
                settledCount++;
                poolPaid += paid;
                poolBytes += bytesPaid;
            }
        }

        if (poolPaid != 0) {
            p.totalRedeemed += poolPaid;
            // Shorten the array to the lanes that paid; `settledCount` is
            // bounded by the allocated length.
            // solhint-disable-next-line no-inline-assembly
            assembly ("memory-safe") {
                mstore(settled, settledCount)
            }
            emit PoolRedeemed(poolId, msg.sender, settled);
        }
    }

    /// @dev Append one rejection to `log`, allocating its buffer on the first.
    function _logReject(RejectLog memory log, bytes32 poolId, address signer, RejectReason reason) internal pure {
        if (log.count == 0) log.items = new Rejected[](log.capacity);
        log.items[log.count] = Rejected({ poolId: poolId, signer: signer, reason: reason });
        log.count++;
    }

    /// @dev Register a signer's terms by verifying an EIP-712 `Capability`
    ///      signed by the pool owner or one of its issuers. The check is ECDSA
    ///      only: an issuer key, not a contract signature, is how a
    ///      smart-account owner delegates signing. The registration holds the
    ///      larger value of each field over every capability signed for the
    ///      signer and anyone landed: the pool is bound by the most generous
    ///      terms its keys signed, so a provider that holds a capability always
    ///      redeems under at least its terms. A capability that raises neither
    ///      field returns without re-verifying. One that can pay nothing (a zero
    ///      cap, an expiry already past, or an issuer past its `validUntil`) is
    ///      never recorded and not reported. A signature from neither the owner
    ///      nor a key the owner ever made an issuer records nothing and logs an
    ///      `InvalidCapabilitySignature` rejection.
    function _registerCapability(bytes32 poolId, CapabilityReg calldata c, RejectLog memory log) internal {
        address signer = c.signer;
        uint64 spendingCap = c.spendingCap;
        uint64 expiry = c.expiry;
        Authorization storage a = authorized[poolId][signer];
        if (spendingCap <= a.cap && expiry <= a.expiry) return;
        // forge-lint: disable-next-line(block-timestamp)
        if (spendingCap == 0 || expiry <= block.timestamp) return;

        bytes32 structHash = keccak256(abi.encode(CAPABILITY_TYPEHASH, signer, spendingCap, poolId, expiry));
        bytes32 digest = _hashTypedDataV4(structHash);
        // slither-disable-next-line unused-return
        (address recovered, ECDSA.RecoverError err,) = ECDSA.tryRecover(digest, c.r, c.vs);
        if (err != ECDSA.RecoverError.NoError) {
            _logReject(log, poolId, signer, RejectReason.InvalidCapabilitySignature);
            return;
        }
        if (recovered != pools[poolId].owner) {
            uint64 validUntil = issuerValidUntil[poolId][recovered];
            // slither-disable-next-line incorrect-equality
            if (validUntil == 0) {
                _logReject(log, poolId, signer, RejectReason.InvalidCapabilitySignature);
                return;
            }
            // forge-lint: disable-next-line(block-timestamp)
            if (block.timestamp > validUntil) return;
        }
        if (spendingCap > a.cap) a.cap = spendingCap;
        if (expiry > a.expiry) a.expiry = expiry;
    }

    /// @dev The cumulative-`min` redemption core (ADR 003 § Redemption
    ///      behavior) for the payee `msg.sender`. Returns the USDC `paid`, the
    ///      paid-proportional `bytesPaid`, and the lane's new cumulative, or
    ///      zeros on a voucher that writes no state: a transient-empty one (an
    ///      unregistered signer, an expired capability, a cumulative at or
    ///      below the watermark, or a drained pool or spent cap), or one with a
    ///      bad signature or a malformed chain, which `_checkClaim` logs as a
    ///      rejection. Touches no pool storage and moves no money.
    function _applyVoucher(bytes32 poolId, LaneVoucher calldata v, uint64 remaining, RejectLog memory log)
        internal
        returns (uint64 paid, uint64 bytesPaid, uint64 newCumulative)
    {
        address signer = v.signer;

        Authorization storage a = authorized[poolId][signer];
        if (a.cap == 0 && a.expiry == 0) return (0, 0, 0);

        (bool valid, uint64 claimed, uint64 claimedBytes) = _checkClaim(poolId, v, log);
        if (!valid) return (0, 0, 0);

        // forge-lint: disable-next-line(block-timestamp)
        if (block.timestamp >= a.expiry) return (0, 0, 0);

        Lane storage w = watermark[poolId][signer][msg.sender];
        if (claimed <= w.amount) return (0, 0, 0);

        uint64 desired = claimed - w.amount;
        paid = uint64(Math.min(desired, Math.min(a.cap - a.spent, remaining)));
        if (paid == 0) return (0, 0, 0);

        // Bytes advance in proportion to the payment that covers them, so a
        // partial payment credits only its share of the new bytes.
        // `bytesPaid <= bytesDelta` because `paid <= desired`.
        uint64 bytesDelta = claimedBytes > w.bytesDelivered ? claimedBytes - w.bytesDelivered : 0;
        bytesPaid = uint64(Math.mulDiv(bytesDelta, paid, desired));

        w.amount += paid;
        w.bytesDelivered += bytesPaid;
        a.spent += paid;
        newCumulative = w.amount;
    }

    /// @dev Resolve the claim `v` authorizes and verify its signature. Returns
    ///      `valid == false`, with the reason logged, on a malformed chain or a
    ///      bad signature.
    function _checkClaim(bytes32 poolId, LaneVoucher calldata v, RejectLog memory log)
        internal
        view
        returns (bool valid, uint64 claimed, uint64 claimedBytes)
    {
        bool resolved;
        RejectReason reason;
        uint256 chunkPrice;
        (resolved, reason, claimed, claimedBytes, chunkPrice) = _resolveClaim(v);
        if (resolved && !_verifyVoucher(poolId, v, chunkPrice)) {
            (resolved, reason) = (false, RejectReason.InvalidVoucherSignature);
        }
        if (!resolved) _logReject(log, poolId, v.signer, reason);
        valid = resolved;
    }

    /// @dev Resolve a voucher's chain into the claim it authorizes (ADR 003 §
    ///      Hash-chain metering (`PayWord`)): unpack `chainMeter`, walk
    ///      `preimage` forward `chainIndex` times to `chainRoot`, and extend
    ///      the anchor by `chainIndex` chunks. A sealed voucher (zero root,
    ///      zero preimage, zero meter) resolves to exactly `cumulative`.
    ///      Returns `ok == false` and the `reason` on a malformed chain.
    function _resolveClaim(LaneVoucher calldata v)
        internal
        pure
        returns (bool ok, RejectReason reason, uint64 claimed, uint64 claimedBytes, uint256 chunkPrice)
    {
        uint256 meter = v.chainMeter;
        if (meter >> 72 != 0) return (false, RejectReason.ChainMeterReservedNonZero, 0, 0, 0);
        chunkPrice = uint256(uint64(meter >> 8));
        uint256 chainIndex = uint256(uint8(meter));

        bytes32 walked = v.preimage;
        for (uint256 i = 0; i < chainIndex; i++) {
            walked = keccak256(abi.encodePacked(walked));
        }
        if (walked != v.chainRoot) return (false, RejectReason.BadPreimage, 0, 0, 0);

        // Derived from calldata rather than read from a signed `uint64`, so
        // both are bounded here before narrowing.
        uint256 wideClaimed = uint256(v.cumulative) + chainIndex * chunkPrice;
        uint256 wideBytes = uint256(v.bytesDelivered) + chainIndex * CHUNK_BYTES;
        if (wideClaimed > type(uint64).max || wideBytes > type(uint64).max) {
            return (false, RejectReason.ClaimOverflow, 0, 0, 0);
        }

        ok = true;
        claimed = uint64(wideClaimed);
        claimedBytes = uint64(wideBytes);
    }

    /// @dev Whether `v`'s EIP-712 `Voucher` signature recovers to `v.signer`
    ///      with `msg.sender` as the `provider`. A voucher signer is an EOA:
    ///      the check is a plain `ecrecover` over the compact pair, which keeps
    ///      lane calldata static and skips an `EXTCODESIZE` per lane.
    function _verifyVoucher(bytes32 poolId, LaneVoucher calldata v, uint256 chunkPrice) internal view returns (bool) {
        bytes32 structHash = keccak256(
            abi.encode(
                VOUCHER_TYPEHASH, poolId, v.signer, msg.sender, v.cumulative, v.bytesDelivered, v.chainRoot, chunkPrice
            )
        );
        bytes32 digest = _hashTypedDataV4(structHash);
        // slither-disable-next-line unused-return
        (address recovered, ECDSA.RecoverError err,) = ECDSA.tryRecover(digest, v.r, v.vs);
        return err == ECDSA.RecoverError.NoError && recovered == v.signer;
    }
}
