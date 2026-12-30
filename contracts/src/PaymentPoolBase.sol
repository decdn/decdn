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
///         the rest in `pending`.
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

    /// @notice Most operators one `sweep` carries (`SWEEP_BATCH_LIMIT`).
    uint256 public constant MAX_SWEEP_BATCH = SWEEP_BATCH_LIMIT;

    // -----------------------------------------------------------------
    // EIP-712 typing (ADR 003 § EIP-712 Voucher Signature)
    // -----------------------------------------------------------------

    /// @dev Signed by the pool owner or one of its issuers, verified when it
    ///      raises a registered term. Names no provider: a capability is valid
    ///      at every node.
    bytes32 public constant CAPABILITY_TYPEHASH =
        keccak256("Capability(address signer,uint256 spendingCap,bytes32 poolId,uint64 expiry)");

    /// @dev Signer-signed, node-addressed. The signature itself names the
    ///      signer, so no field does. `provider` binds the voucher to a single
    ///      payee, so one node cannot redeem another node's voucher.
    bytes32 public constant VOUCHER_TYPEHASH =
        keccak256("Voucher(bytes32 poolId,address provider,uint256 amount,bytes32 chainRoot,uint256 chunkPrice)");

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
    ///         transaction, in bps (9000 in the reference deployment).
    // forge-lint: disable-next-line(screaming-snake-case-immutable)
    uint256 public immutable operatorBps;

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

    /// @dev Two slots. A pool total is `uint64`: 1.845e19 base units is about
    ///      $18.4 trillion, far above USDC's supply.
    struct Pool {
        address owner;
        Status status;
        uint64 disputeDeadline;
        uint64 deposit;
        uint64 totalRedeemed;
    }

    /// @dev One slot: a signer's terms, its total spend, and its first lane, so
    ///      a signer that pays one node costs one slot. `firstPaid` is the
    ///      amount paid to the first provider that redeemed; zero means none
    ///      has. `firstTag` is the low 80 bits of that provider's address.
    ///      `firstPaid <= spent <= cap` by construction, so a `uint48` cap
    ///      (about $281 million) bounds every amount in the slot.
    ///
    ///      Two providers with one tag share the first lane, and the second is
    ///      paid only above what the first took. An address that matches a given
    ///      tag takes about 2^80 attempts to find, and it moves no money without
    ///      a voucher the signer addressed to it.
    struct Signer {
        uint48 cap;
        uint32 expiry;
        uint48 spent;
        uint48 firstPaid;
        uint80 firstTag;
    }

    /// @notice A signer's terms and total spend, as the views return them.
    struct Authorization {
        uint64 cap;
        uint64 expiry;
        uint64 spent;
    }

    /// @notice One operator's entry in a sweep. The bridge payload is
    ///         `abi.encode(SweepShare[])`, in `sweep` input order.
    struct SweepShare {
        address operator;
        uint256 amount;
    }

    mapping(bytes32 poolId => Pool) internal pools;

    /// @dev Each term is its larger value over every capability landed for the
    ///      signer.
    mapping(bytes32 poolId => mapping(address signer => Signer)) internal signerSlots;

    /// @dev The amount paid on each lane after a signer's first.
    mapping(bytes32 poolId => mapping(address signer => mapping(address provider => uint64))) internal laterLanes;

    /// @dev The unswept protocol share of each operator, in USDC base units.
    mapping(address operator => uint64) internal _pending;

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

    /// @notice A node cashed vouchers against one pool. Emitted once per pool
    ///         group with an entry per lane that paid. An entry packs the signer
    ///         into its high 160 bits and the lane's cumulative paid amount after
    ///         the advance into its low 96, the value a node writes to its paid
    ///         watermark. A node follows this event, filtered on its own
    ///         `provider`, as the single write path for the paid side.
    event PoolRedeemed(bytes32 indexed poolId, address indexed provider, uint256[] lanes);

    /// @notice Why `redeemMany` skipped a claim as caller error.
    enum RejectReason {
        /// The pool is closed, or past its grace window. Skips the whole group.
        PoolClosed,
        /// The capability is not signed for the key its voucher recovers to, by
        /// the pool owner or a key the owner ever made an issuer.
        InvalidCapabilitySignature,
        /// The voucher recovers to no registered signer for this payee: a bad
        /// signature, a wrong field, or a preimage from another chain.
        InvalidVoucherSignature
    }

    /// @notice One claim inside a `ClaimsRejected`. `index` is the claim's
    ///         position in its group's `vouchers`, and zero for `PoolClosed`.
    struct Rejected {
        bytes32 poolId;
        uint256 index;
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

    /// @notice `sweep` sent `amount` for `operator` to the governance chain.
    ///         Emitted once per operator in the batch.
    event Swept(address indexed operator, uint256 amount);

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
    /// @notice No listed operator holds a pending share.
    error NothingToSweep();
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
    /// @param minDeposit_    Minimum credited `openPool` deposit (`0` is dormant).
    /// @param pauser_        The address that may pause inflows.
    constructor(IERC20 usdc_, uint32 disputeWindow_, uint256 operatorBps_, uint64 minDeposit_, address pauser_)
        EIP712("PaymentPool", "1")
    {
        if (address(usdc_) == address(0) || pauser_ == address(0)) revert ZeroAddress();
        if (operatorBps_ > BPS_DENOMINATOR) revert OperatorBpsAboveWhole(operatorBps_);
        usdc = usdc_;
        disputeWindow = disputeWindow_;
        operatorBps = operatorBps_;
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

    /// @notice The registration of one voucher's signer. Names no signer: it is
    ///         checked against the key its voucher recovers to.
    /// @dev    `terms` packs `expiry` (the low 64 bits) and `spendingCap` (the
    ///         rest). The signature is the EIP-2098 compact pair `(r, vs)`.
    ///         3 words, 96 calldata bytes.
    struct CapabilityReg {
        uint256 terms;
        bytes32 r;
        bytes32 vs;
    }

    /// @notice One lane's voucher inside a pool's batch. Names neither its
    ///         pool (the enclosing `PoolBatch` does), nor its payee (the voucher
    ///         is redeemed for `msg.sender`), nor its signer (the signature
    ///         recovers it), nor its chain root (`preimage` hashes to it).
    /// @dev    `claim` packs `chainIndex` (the low 8 bits), `chunkPrice` (the
    ///         next 64) and the cumulative amount (the rest). The signature is
    ///         the EIP-2098 compact pair `(r, vs)`. 4 words, 128 calldata bytes.
    struct LaneVoucher {
        uint256 claim;
        bytes32 r;
        bytes32 vs;
        bytes32 preimage;
    }

    /// @notice Everything a node redeems against one pool. `capabilities[i]`
    ///         registers the signer of `vouchers[i]`, so the vouchers that need
    ///         a registration come first.
    struct PoolBatch {
        bytes32 poolId;
        CapabilityReg[] capabilities;
        LaneVoucher[] vouchers;
    }

    /// @dev The rejections one `redeemMany` call collects. `items` stays
    ///      unallocated until the first rejection, which sizes it to
    ///      `capacity`: one entry per group and voucher.
    struct RejectLog {
        Rejected[] items;
        uint256 count;
        uint256 capacity;
    }

    /// @notice The sole redemption entry point (ADR 003 § Redemption and Close):
    ///         per pool, register each voucher's signer when a capability rides
    ///         with it, then redeem the voucher. Pays `operatorBps` of the total
    ///         paid to `msg.sender` in the same transaction and accrues the rest
    ///         in `pending[msg.sender]`.
    /// @dev    A claim that is caller error is skipped and reported in one
    ///         `ClaimsRejected`: a closed pool skips its group, a capability
    ///         signed by neither the owner nor an issuer registers nothing, and
    ///         a voucher that recovers to no registered signer pays nothing. A
    ///         transient-empty voucher pays nothing and is not reported. One
    ///         bad claim never blocks the rest of the batch. Every lane advance
    ///         lands before the single transfer.
    function redeemMany(PoolBatch[] calldata batches) external nonReentrant returns (uint256 totalPaid) {
        RejectLog memory log;
        for (uint256 b = 0; b < batches.length; b++) {
            log.capacity += 1 + batches[b].vouchers.length;
        }

        for (uint256 b = 0; b < batches.length; b++) {
            totalPaid += _redeemPool(batches[b], log);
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
            _pending[msg.sender] += (totalPaid - operatorShare).toUint64();
            if (operatorShare != 0) usdc.safeTransfer(msg.sender, operatorShare);
        }
    }

    // -----------------------------------------------------------------
    // Sweep
    // -----------------------------------------------------------------

    /// @notice Send each listed operator's pending protocol share to the
    ///         governance chain in one bridge transfer.
    ///         Permissionless. Takes 1 to `MAX_SWEEP_BATCH` operators. Skips an
    ///         entry with no pending share, so a repeated entry or an operator
    ///         swept first by someone else never reverts the batch. Needs a
    ///         non-zero batch total; the caller decides when a total is worth
    ///         the receive on the governance chain. Resets every swept
    ///         `pending` before the bridge call.
    function sweep(address[] calldata operators) external nonReentrant {
        uint256 n = operators.length;
        if (n == 0 || n > MAX_SWEEP_BATCH) revert BadSweepBatch(n);
        SweepShare[] memory found = new SweepShare[](n);
        uint256 k = 0;
        uint256 total = 0;
        for (uint256 i = 0; i < n; i++) {
            address operator = operators[i];
            uint256 amount = _pending[operator];
            // slither-disable-next-line incorrect-equality
            if (amount == 0) continue;
            delete _pending[operator];
            found[k++] = SweepShare({ operator: operator, amount: amount });
            total += amount;
            emit Swept(operator, amount);
        }
        // A zero test on a summed amount, not a balance comparison.
        // slither-disable-next-line incorrect-equality
        if (total == 0) revert NothingToSweep();
        SweepShare[] memory shares = new SweepShare[](k);
        for (uint256 i = 0; i < k; i++) {
            shares[i] = found[i];
        }
        uint256 fee = _sweepFee(total);
        emit SweepSent(total, fee);
        _sendSweep(shares, total, fee);
    }

    /// @notice An operator's unswept protocol share, in USDC base units.
    function pending(address operator) external view returns (uint256) {
        return _pending[operator];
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
        return _authorization(poolId, signer);
    }

    /// @notice One `getAuthorization(poolIds[i], signers[i])` per pair, in input
    ///         order. Reverts `LengthMismatch` when the arrays differ in length.
    function getAuthorizations(bytes32[] calldata poolIds, address[] calldata signers)
        external
        view
        returns (Authorization[] memory auths)
    {
        if (poolIds.length != signers.length) revert LengthMismatch();
        auths = new Authorization[](poolIds.length);
        for (uint256 i = 0; i < poolIds.length; i++) {
            auths[i] = _authorization(poolIds[i], signers[i]);
        }
    }

    /// @notice The cumulative amount paid on the lane `(poolId, signer, provider)`.
    function getWatermark(bytes32 poolId, address signer, address provider) external view returns (uint64) {
        return _paidOn(poolId, signer, provider);
    }

    /// @notice One `getWatermark(poolIds[i], signers[i], providers[i])` per
    ///         triple, in input order. Reverts `LengthMismatch` when the arrays
    ///         differ in length.
    function getWatermarks(bytes32[] calldata poolIds, address[] calldata signers, address[] calldata providers)
        external
        view
        returns (uint64[] memory paid)
    {
        if (poolIds.length != signers.length || poolIds.length != providers.length) revert LengthMismatch();
        paid = new uint64[](poolIds.length);
        for (uint256 i = 0; i < poolIds.length; i++) {
            paid[i] = _paidOn(poolIds[i], signers[i], providers[i]);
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

    function _authorization(bytes32 poolId, address signer) internal view returns (Authorization memory) {
        Signer memory s = signerSlots[poolId][signer];
        return Authorization({ cap: s.cap, expiry: s.expiry, spent: s.spent });
    }

    function _paidOn(bytes32 poolId, address signer, address provider) internal view returns (uint64) {
        Signer memory s = signerSlots[poolId][signer];
        return _isFirstLane(s, provider) ? s.firstPaid : laterLanes[poolId][signer][provider];
    }

    /// @dev The low 80 bits of `provider`, which name it in `Signer.firstTag`.
    function _tagOf(address provider) internal pure returns (uint80) {
        return uint80(uint160(provider));
    }

    /// @dev Whether `provider`'s lane is the one in the signer's slot: it holds
    ///      the slot, or no provider does yet.
    function _isFirstLane(Signer memory s, address provider) internal pure returns (bool) {
        return s.firstPaid == 0 || s.firstTag == _tagOf(provider);
    }

    /// @dev Redeem one pool group for `msg.sender`: gate the pool's status, then
    ///      redeem every voucher. Returns the group's paid total. A closed pool,
    ///      or one past its grace window, logs one `PoolClosed` rejection and
    ///      writes nothing.
    function _redeemPool(PoolBatch calldata batch, RejectLog memory log) internal returns (uint64 poolPaid) {
        bytes32 poolId = batch.poolId;
        Pool storage p = pools[poolId];

        if (
            p.status == Status.Closed
                // forge-lint: disable-next-line(block-timestamp)
                || (p.status == Status.Closing && block.timestamp >= p.disputeDeadline)
        ) {
            _logReject(log, poolId, 0, RejectReason.PoolClosed);
            return 0;
        }

        uint64 remaining = p.deposit - p.totalRedeemed;
        uint256[] memory settled;
        (poolPaid, settled) = _redeemLanes(poolId, batch.capabilities, batch.vouchers, remaining, log);
        if (poolPaid != 0) {
            p.totalRedeemed += poolPaid;
            emit PoolRedeemed(poolId, msg.sender, settled);
        }
    }

    /// @dev Redeem every voucher of a group against a pool with `remaining`
    ///      left. Returns the total paid and the `PoolRedeemed` entries.
    function _redeemLanes(
        bytes32 poolId,
        CapabilityReg[] calldata capabilities,
        LaneVoucher[] calldata vouchers,
        uint64 remaining,
        RejectLog memory log
    ) internal returns (uint64 poolPaid, uint256[] memory settled) {
        // Room for every voucher. The length then counts the lanes that paid.
        settled = new uint256[](vouchers.length);
        // solhint-disable-next-line no-inline-assembly
        assembly ("memory-safe") {
            mstore(settled, 0)
        }
        for (uint256 i = 0; i < vouchers.length; i++) {
            (uint64 paid, uint256 lane) = _redeemLane(poolId, capabilities, vouchers[i], i, remaining - poolPaid, log);
            if (paid != 0) {
                poolPaid += paid;
                // solhint-disable-next-line no-inline-assembly
                assembly ("memory-safe") {
                    let count := add(mload(settled), 1)
                    mstore(settled, count)
                    mstore(add(settled, shl(5, count)), lane)
                }
            }
        }
    }

    /// @dev Append one rejection to `log`, allocating its buffer on the first.
    function _logReject(RejectLog memory log, bytes32 poolId, uint256 index, RejectReason reason) internal pure {
        if (log.count == 0) log.items = new Rejected[](log.capacity);
        log.items[log.count] = Rejected({ poolId: poolId, index: index, reason: reason });
        log.count++;
    }

    /// @dev The cumulative-`min` redemption core (ADR 003 § Redemption and
    ///      Close) for `v`, voucher `i` of its group, and the payee `msg.sender`:
    ///      recover the signer, register `capabilities[i]` when there is one, and
    ///      advance the lane. Reads the signer's slot once and writes it at most
    ///      once. Returns the USDC `paid` and the lane's `PoolRedeemed` entry.
    ///
    ///      `paid` is zero on a transient-empty voucher (an expired or
    ///      unregistrable capability, a cumulative at or below the watermark, or
    ///      a drained pool or spent cap) and on a rejected one, which is logged.
    ///      A capability that raises the signer's terms lands in both cases
    ///      where it verifies. Touches no pool storage and moves no money.
    function _redeemLane(
        bytes32 poolId,
        CapabilityReg[] calldata capabilities,
        LaneVoucher calldata v,
        uint256 i,
        uint64 remaining,
        RejectLog memory log
    ) internal returns (uint64 paid, uint256 lane) {
        (address signer, uint256 claimed) = _recoverClaim(poolId, v);
        if (signer == address(0)) {
            _logReject(log, poolId, i, RejectReason.InvalidVoucherSignature);
            return (0, 0);
        }

        (Signer memory s, bool raised) = _loadSigner(poolId, signer, capabilities, i, log);
        (paid, lane) = _advanceLane(poolId, signer, s, claimed, remaining);
        if (raised || paid != 0) signerSlots[poolId][signer] = s;
    }

    /// @dev Read `signer`'s slot and raise its terms to `capabilities[i]` when
    ///      there is one. Logs a capability that is not validly signed, and a
    ///      signer with neither a registration nor a capability.
    function _loadSigner(
        bytes32 poolId,
        address signer,
        CapabilityReg[] calldata capabilities,
        uint256 i,
        RejectLog memory log
    ) internal view returns (Signer memory s, bool raised) {
        s = signerSlots[poolId][signer];
        if (i < capabilities.length) {
            bool valid;
            (valid, raised) = _raiseTerms(poolId, signer, s, capabilities[i]);
            if (!valid) _logReject(log, poolId, i, RejectReason.InvalidCapabilitySignature);
        } else if (s.cap == 0) {
            _logReject(log, poolId, i, RejectReason.InvalidVoucherSignature);
        }
    }

    /// @dev Advance `msg.sender`'s lane toward `claimed` by what the signer's cap
    ///      and the pool's `remaining` allow. Updates `s`, which the caller
    ///      stores. Returns the USDC `paid` and the lane's `PoolRedeemed` entry,
    ///      or zeros when nothing is payable.
    function _advanceLane(bytes32 poolId, address signer, Signer memory s, uint256 claimed, uint64 remaining)
        internal
        returns (uint64 paid, uint256 lane)
    {
        // An unregistered signer has a zero expiry.
        // forge-lint: disable-next-line(block-timestamp)
        if (block.timestamp >= s.expiry) return (0, 0);

        bool first = _isFirstLane(s, msg.sender);
        uint256 cumulative = first ? s.firstPaid : laterLanes[poolId][signer][msg.sender];
        if (claimed <= cumulative) return (0, 0);
        paid = uint64(Math.min(claimed - cumulative, Math.min(s.cap - s.spent, remaining)));
        if (paid == 0) return (0, 0);

        // `paid <= cap - spent` and `cumulative <= spent`, so neither sum passes
        // `cap` and each narrowing below is exact.
        cumulative += paid;
        s.spent += uint48(paid);
        if (first) {
            s.firstPaid = uint48(cumulative);
            s.firstTag = _tagOf(msg.sender);
        } else {
            laterLanes[poolId][signer][msg.sender] = uint64(cumulative);
        }
        lane = (uint256(uint160(signer)) << 96) | cumulative;
    }

    /// @dev Raise the terms in `s` to those of `c`, an EIP-712 `Capability` for
    ///      `signer` signed by the pool owner or one of its issuers. The check
    ///      is ECDSA only: an issuer key, not a contract signature, is how a
    ///      smart-account owner delegates signing. The registration holds the
    ///      larger value of each field over every capability signed for the
    ///      signer and anyone landed: the pool is bound by the most generous
    ///      terms its keys signed, so a provider that holds a capability always
    ///      redeems under at least its terms. The slot stores a cap or an expiry
    ///      past its width as the largest it holds.
    ///
    ///      A capability that raises neither field returns without verifying.
    ///      One that can pay nothing (a zero cap, an expiry already past, or an
    ///      issuer past its `validUntil`) raises nothing. `valid` is false only
    ///      on a signature from neither the owner nor a key the owner ever made
    ///      an issuer.
    function _raiseTerms(bytes32 poolId, address signer, Signer memory s, CapabilityReg calldata c)
        internal
        view
        returns (bool valid, bool raised)
    {
        uint256 spendingCap = c.terms >> 64;
        uint256 expiry = uint64(c.terms);
        uint48 cap = uint48(Math.min(spendingCap, type(uint48).max));
        uint32 until = uint32(Math.min(expiry, type(uint32).max));
        if (cap <= s.cap && until <= s.expiry) return (true, false);
        // forge-lint: disable-next-line(block-timestamp)
        if (cap == 0 || until <= block.timestamp) return (true, false);

        bytes32 structHash = keccak256(abi.encode(CAPABILITY_TYPEHASH, signer, spendingCap, poolId, expiry));
        // slither-disable-next-line unused-return
        (address recovered, ECDSA.RecoverError err,) = ECDSA.tryRecover(_hashTypedDataV4(structHash), c.r, c.vs);
        if (err != ECDSA.RecoverError.NoError) return (false, false);
        if (recovered != pools[poolId].owner) {
            uint64 validUntil = issuerValidUntil[poolId][recovered];
            // slither-disable-next-line incorrect-equality
            if (validUntil == 0) return (false, false);
            // forge-lint: disable-next-line(block-timestamp)
            if (block.timestamp > validUntil) return (true, false);
        }
        if (cap > s.cap) s.cap = cap;
        if (until > s.expiry) s.expiry = until;
        return (true, true);
    }

    /// @dev Resolve `v`'s chain into the amount it claims (ADR 003 § Hash-chain
    ///      metering (`PayWord`)) and recover its signer, with `msg.sender` as
    ///      the `provider`. The chain root is what `preimage` hashes to in
    ///      `chainIndex` steps, so a preimage from another chain, like any wrong
    ///      field, recovers a key no owner registered. A sealed voucher (zero
    ///      preimage, price and index) claims exactly its cumulative amount.
    ///      Returns `address(0)` for a malformed signature.
    ///
    ///      A voucher signer is an EOA: the check is a plain `ecrecover` over the
    ///      compact pair, which keeps lane calldata static and skips an
    ///      `EXTCODESIZE` per lane.
    function _recoverClaim(bytes32 poolId, LaneVoucher calldata v)
        internal
        view
        returns (address signer, uint256 claimed)
    {
        uint256 chainIndex = uint8(v.claim);
        uint256 chunkPrice = uint64(v.claim >> 8);
        uint256 amount = v.claim >> 72;
        bytes32 structHash = keccak256(
            abi.encode(VOUCHER_TYPEHASH, poolId, msg.sender, amount, _chainRoot(v.preimage, chainIndex), chunkPrice)
        );
        // On an error the recovered address is zero.
        // slither-disable-next-line unused-return
        (signer,,) = ECDSA.tryRecover(_hashTypedDataV4(structHash), v.r, v.vs);
        // `amount` is under 2^184 and the product under 2^72.
        claimed = amount + chainIndex * chunkPrice;
    }

    /// @dev Hash `preimage` forward `steps` times. Works in scratch space: an
    ///      abandoned chain is up to 255 steps.
    function _chainRoot(bytes32 preimage, uint256 steps) internal pure returns (bytes32 root) {
        // solhint-disable-next-line no-inline-assembly
        assembly ("memory-safe") {
            mstore(0x00, preimage)
            for { } steps { steps := sub(steps, 1) } { mstore(0x00, keccak256(0x00, 0x20)) }
            root := mload(0x00)
        }
    }
}
