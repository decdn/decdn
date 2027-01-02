// SPDX-License-Identifier: MIT
pragma solidity 0.8.28;

import { Test } from "forge-std/Test.sol";
import { Vm } from "forge-std/Vm.sol";
import { IERC20 } from "@openzeppelin/contracts/token/ERC20/IERC20.sol";
import { Pausable } from "@openzeppelin/contracts/utils/Pausable.sol";

import { FeeRouter } from "../../src/FeeRouter.sol";
import { PaymentPoolBase } from "../../src/PaymentPoolBase.sol";
import { IMessageTransmitterV2, ITokenMessengerV2 } from "../../src/interfaces/ICctpV2.sol";

/// @notice The deployed `TokenMessengerV2` functions that only this test calls.
interface ITokenMessengerV2Extra {
    function depositForBurnWithHook(
        uint256 amount,
        uint32 destinationDomain,
        bytes32 mintRecipient,
        address burnToken,
        bytes32 destinationCaller,
        uint256 maxFee,
        uint32 minFinalityThreshold,
        bytes calldata hookData
    ) external;

    function localMinter() external view returns (address);
}

/// @notice The attester administration of the deployed `MessageTransmitterV2`.
interface ITransmitterAdmin {
    function attesterManager() external view returns (address);
    function enableAttester(address attester) external;
    function signatureThreshold() external view returns (uint256);
    function localDomain() external view returns (uint32);
}

/// @notice The per-message burn limit of the deployed `TokenMinterV2`.
interface ITokenMinterLimits {
    function burnLimitsPerMessage(address token) external view returns (uint256);
}

/// @notice The mint administration of Circle's `FiatToken`.
interface IFiatToken is IERC20 {
    function masterMinter() external view returns (address);
    function configureMinter(address minter, uint256 allowance) external returns (bool);
    function mint(address to, uint256 amount) external returns (bool);
}

/// @notice A `PaymentPool` sweep from Arbitrum One to a `FeeRouter` on Ethereum
///         through Circle's deployed CCTP V2 contracts, on two forks. Two test
///         keys that the real attester manager enables sign the messages, so the
///         deployed signature threshold stays in force.
/// @dev    Needs the network, so the default profile leaves `test/fork/` out.
///         Run it with `FOUNDRY_PROFILE=fork forge test`. `ARBITRUM_RPC_URL` and
///         `ETHEREUM_RPC_URL` replace the public endpoints; the pinned blocks
///         need an archive node. The pool deploys by artifact name: an import of
///         `PaymentPool` would compile this file through the IR pipeline, which
///         runs out of stack on it.
contract CctpSweepForkTest is Test {
    string internal constant ARBITRUM_RPC = "https://arbitrum-one.public.blastapi.io";
    string internal constant ETHEREUM_RPC = "https://eth-mainnet.public.blastapi.io";
    uint256 internal constant ARBITRUM_BLOCK = 538_730_000;
    uint256 internal constant ETHEREUM_BLOCK = 26_759_500;

    /// @dev Both contracts have the same address on the two chains.
    ITokenMessengerV2 internal constant MESSENGER = ITokenMessengerV2(0x28b5a0e9C621a5BadaA536219b3a228C8168cf5d);
    address internal constant TRANSMITTER = 0x81D40F21F12A8F0E3252Bccb954D722d4c464B64;
    IFiatToken internal constant ARBITRUM_USDC = IFiatToken(0xaf88d065e77c8cC2239327C5EDb3A432268e5831);
    IFiatToken internal constant ETHEREUM_USDC = IFiatToken(0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48);

    uint32 internal constant ETHEREUM_DOMAIN = 0;
    uint32 internal constant ARBITRUM_DOMAIN = 3;
    uint256 internal constant MIN_SWEEP = 25e6;

    /// @dev Byte offsets in a `MessageV2`; the burn body starts at 148.
    uint256 internal constant NONCE = 12;
    uint256 internal constant DESTINATION_CALLER = 108;
    uint256 internal constant FINALITY_EXECUTED = 144;
    uint256 internal constant BODY = 148;
    uint256 internal constant FEE_EXECUTED = BODY + 164;

    bytes32 internal constant MESSAGE_SENT = keccak256("MessageSent(bytes)");

    uint256 internal arbitrum;
    uint256 internal ethereum;
    PaymentPoolBase internal pool;
    FeeRouter internal router;

    address internal recipient = makeAddr("fee recipient");
    address internal admin = makeAddr("admin");
    address internal pauser = makeAddr("pauser");
    address internal stranger = makeAddr("stranger");
    uint256[2] internal attesterKeys;
    uint256 internal nextNonce = 1;

    function setUp() public {
        ethereum = vm.createSelectFork(vm.envOr("ETHEREUM_RPC_URL", ETHEREUM_RPC), ETHEREUM_BLOCK);
        assertEq(ITransmitterAdmin(TRANSMITTER).localDomain(), ETHEREUM_DOMAIN);
        router = new FeeRouter(ETHEREUM_USDC, recipient, admin);
        vm.startPrank(admin);
        router.grantRole(router.FOUNDATION_ROLE(), admin);
        router.grantRole(router.PAUSER_ROLE(), pauser);
        vm.stopPrank();
        _enableTestAttesters();

        arbitrum = vm.createSelectFork(vm.envOr("ARBITRUM_RPC_URL", ARBITRUM_RPC), ARBITRUM_BLOCK);
        assertEq(ITransmitterAdmin(TRANSMITTER).localDomain(), ARBITRUM_DOMAIN);
        pool = _newPool();
    }

    // -----------------------------------------------------------------
    // Burn
    // -----------------------------------------------------------------

    /// The messenger accepts a burn with no hook data, and its message names the
    /// router as the recipient and leaves the caller open.
    function test_burnWithoutHookIsAccepted() public {
        uint256 amount = 1_234_567_891;
        _accrue(amount);
        uint256 supply = ARBITRUM_USDC.totalSupply();

        bytes memory sent = _sweep();

        assertEq(ARBITRUM_USDC.totalSupply(), supply - amount, "burned");
        assertEq(ARBITRUM_USDC.balanceOf(address(pool)), 0, "pool balance");
        assertEq(ARBITRUM_USDC.allowance(address(pool), address(MESSENGER)), 0, "allowance");
        assertEq(pool.unsweptFees(), 0, "fee total");

        // The attesters fill the nonce and the executed finality.
        bytes memory header = abi.encodePacked(
            uint32(1),
            ARBITRUM_DOMAIN,
            ETHEREUM_DOMAIN,
            bytes32(0),
            _word(address(MESSENGER)),
            _word(address(MESSENGER)),
            bytes32(0),
            uint32(2000),
            uint32(0)
        );
        // maxFee, feeExecuted and expirationBlock are zero, and nothing follows.
        bytes memory body = abi.encodePacked(
            uint32(1),
            _word(address(ARBITRUM_USDC)),
            _word(address(router)),
            amount,
            _word(address(pool)),
            new bytes(96)
        );
        assertEq(sent, bytes.concat(header, body), "message");
    }

    /// The hook variant refuses empty hook data, so the sweep needs
    /// `depositForBurn`.
    function test_hookVariantRefusesEmptyHook() public {
        _mint(ARBITRUM_USDC, address(this), MIN_SWEEP);
        ARBITRUM_USDC.approve(address(MESSENGER), MIN_SWEEP);
        vm.expectRevert("Hook data is empty");
        ITokenMessengerV2Extra(address(MESSENGER))
            .depositForBurnWithHook(
                MIN_SWEEP, ETHEREUM_DOMAIN, _word(address(router)), address(ARBITRUM_USDC), bytes32(0), 0, 2000, ""
            );
    }

    /// CCTP refuses a burn to its own chain, so a pool on Ethereum cannot sweep
    /// to a router on Ethereum: the messenger has no remote messenger for its
    /// own domain.
    function test_burnToTheLocalDomainIsRefused() public {
        vm.selectFork(ethereum);
        _mint(ETHEREUM_USDC, address(this), MIN_SWEEP);
        ETHEREUM_USDC.approve(address(MESSENGER), MIN_SWEEP);
        vm.expectRevert("No TokenMessenger for domain");
        MESSENGER.depositForBurn(
            MIN_SWEEP, ETHEREUM_DOMAIN, _word(address(router)), address(ETHEREUM_USDC), bytes32(0), 0, 2000
        );
    }

    /// A total at the minter's per-message limit sweeps. One unit above it
    /// reverts and keeps the fee total.
    function test_burnLimitBoundsOneSweep() public {
        uint256 limit = ITokenMinterLimits(ITokenMessengerV2Extra(address(MESSENGER)).localMinter())
            .burnLimitsPerMessage(address(ARBITRUM_USDC));
        _accrue(limit + 1);
        vm.expectRevert("Burn amount exceeds per tx limit");
        pool.sweep();
        assertEq(pool.unsweptFees(), limit + 1, "fee total kept");
        assertEq(ARBITRUM_USDC.balanceOf(address(pool)), limit + 1, "balance kept");

        pool = _newPool();
        _accrue(limit);
        pool.sweep();
        assertEq(pool.unsweptFees(), 0);
    }

    /// The deployed messengers have no `getMinFeeAmount`, so the probe reads 0
    /// and the burn allows no fee.
    function test_feeProbeReadsZeroOnDeployedMessengers() public {
        (bool ok, bytes memory ret) =
            address(MESSENGER).staticcall(abi.encodeCall(ITokenMessengerV2.getMinFeeAmount, (MIN_SWEEP)));
        assertFalse(ok, "Arbitrum messenger answers");
        assertEq(ret.length, 0);
        _accrue(MIN_SWEEP);
        assertEq(uint256(_read(_sweep(), BODY + 132)), 0, "maxFee");

        vm.selectFork(ethereum);
        (ok,) = address(MESSENGER).staticcall(abi.encodeCall(ITokenMessengerV2.getMinFeeAmount, (MIN_SWEEP)));
        assertFalse(ok, "Ethereum messenger answers");
    }

    /// A messenger that answers `getMinFeeAmount` sets the burn's `maxFee`, and
    /// the receive mints the amount less the executed fee.
    function test_feeProbeFollowsAMessengerWithAMinimumFee() public {
        uint256 fee = 2500;
        _accrue(MIN_SWEEP);
        vm.mockCall(address(MESSENGER), abi.encodeCall(ITokenMessengerV2.getMinFeeAmount, (MIN_SWEEP)), abi.encode(fee));
        bytes memory message = _finalize(_sweep());
        assertEq(uint256(_read(message, BODY + 132)), fee, "maxFee");

        _write(message, FEE_EXECUTED, bytes32(fee));
        vm.selectFork(ethereum);
        _receive(message);
        assertEq(ETHEREUM_USDC.balanceOf(address(router)), MIN_SWEEP - fee);
    }

    /// With a zero `maxFee`, even the attesters cannot take a fee from the mint.
    function test_zeroMaxFeeRefusesAnExecutedFee() public {
        _accrue(MIN_SWEEP);
        bytes memory message = _finalize(_sweep());
        _write(message, FEE_EXECUTED, bytes32(uint256(1)));
        bytes memory attestation = _attest(message);

        vm.selectFork(ethereum);
        vm.expectRevert("Fee exceeds max fee");
        vm.prank(stranger);
        IMessageTransmitterV2(TRANSMITTER).receiveMessage(message, attestation);
    }

    // -----------------------------------------------------------------
    // Receive
    // -----------------------------------------------------------------

    /// An address with no role receives the sweep.
    function test_strangerCanReceive() public {
        bytes memory message = _sweepMessage(MIN_SWEEP);
        vm.selectFork(ethereum);
        assertEq(ETHEREUM_USDC.balanceOf(address(router)), 0);
        _receive(message);
        assertEq(ETHEREUM_USDC.balanceOf(address(router)), MIN_SWEEP);
    }

    /// The transmitter enforces a named destination caller, so the open receive
    /// comes from the sweep's zero.
    function test_namedCallerWouldRefuseAStranger() public {
        bytes memory message = _sweepMessage(MIN_SWEEP);
        _write(message, DESTINATION_CALLER, _word(address(router)));
        bytes memory attestation = _attest(message);

        vm.selectFork(ethereum);
        vm.expectRevert("Invalid caller for message");
        vm.prank(stranger);
        IMessageTransmitterV2(TRANSMITTER).receiveMessage(message, attestation);
    }

    /// The transmitter still checks signatures on the fork.
    function test_unknownAttesterIsRefused() public {
        bytes memory message = _sweepMessage(MIN_SWEEP);
        (, uint256 keyA) = makeAddrAndKey("unknown attester a");
        (, uint256 keyB) = makeAddrAndKey("unknown attester b");
        bytes memory attestation = _attestWith(message, keyA, keyB);

        vm.selectFork(ethereum);
        vm.expectRevert("Invalid signature: not attester");
        vm.prank(stranger);
        IMessageTransmitterV2(TRANSMITTER).receiveMessage(message, attestation);
    }

    /// The swept amount reaches the router, then the fee recipient, to the unit.
    function test_exactAmountReachesRouterThenRecipient() public {
        uint256 amount = 1_234_567_891;
        bytes memory message = _sweepMessage(amount);
        vm.selectFork(ethereum);
        uint256 supply = ETHEREUM_USDC.totalSupply();

        _receive(message);
        assertEq(ETHEREUM_USDC.totalSupply(), supply + amount, "minted");
        assertEq(ETHEREUM_USDC.balanceOf(address(router)), amount, "router");
        assertEq(ETHEREUM_USDC.balanceOf(recipient), 0, "recipient before forward");

        vm.prank(stranger);
        router.forward();
        assertEq(ETHEREUM_USDC.balanceOf(address(router)), 0, "router after forward");
        assertEq(ETHEREUM_USDC.balanceOf(recipient), amount, "recipient");
    }

    /// A message mints once.
    function test_replayReverts() public {
        bytes memory message = _sweepMessage(MIN_SWEEP);
        bytes memory attestation = _attest(message);
        vm.selectFork(ethereum);
        _receive(message);

        vm.expectRevert("Nonce already used");
        vm.prank(stranger);
        IMessageTransmitterV2(TRANSMITTER).receiveMessage(message, attestation);
        assertEq(ETHEREUM_USDC.balanceOf(address(router)), MIN_SWEEP);

        vm.prank(stranger);
        router.forward();
        vm.expectRevert("Nonce already used");
        vm.prank(stranger);
        IMessageTransmitterV2(TRANSMITTER).receiveMessage(message, attestation);
    }

    /// One `forward` pays out every sweep received before it, in any order.
    function test_severalReceivesNeedOneForward() public {
        bytes memory first = _sweepMessage(MIN_SWEEP);
        bytes memory second = _sweepMessage(40_000_001);
        bytes memory third = _sweepMessage(7_000_000_003);

        vm.selectFork(ethereum);
        _receive(third);
        _receive(first);
        _receive(second);
        uint256 total = MIN_SWEEP + 40_000_001 + 7_000_000_003;
        assertEq(ETHEREUM_USDC.balanceOf(address(router)), total);

        router.forward();
        assertEq(ETHEREUM_USDC.balanceOf(recipient), total);
        vm.expectRevert(FeeRouter.ZeroAmount.selector);
        router.forward();
    }

    /// A paused router still receives. The USDC waits until the unpause.
    function test_pausedRouterStillReceives() public {
        bytes memory message = _sweepMessage(MIN_SWEEP);
        vm.selectFork(ethereum);
        vm.prank(pauser);
        router.pause();

        _receive(message);
        assertEq(ETHEREUM_USDC.balanceOf(address(router)), MIN_SWEEP);
        vm.expectRevert(Pausable.EnforcedPause.selector);
        router.forward();

        vm.prank(pauser);
        router.unpause();
        router.forward();
        assertEq(ETHEREUM_USDC.balanceOf(recipient), MIN_SWEEP);
    }

    // -----------------------------------------------------------------
    // Gas
    // -----------------------------------------------------------------

    /// Logs the gas of each step as its own transaction. The `fork` profile sets
    /// `isolate`, so a figure includes the base cost and cold storage access.
    function test_gas() public {
        _accrue(MIN_SWEEP);
        vm.recordLogs();
        pool.sweep();
        _logGas("sweep (Arbitrum, L2 execution only)");
        bytes memory first = _finalize(_sentMessage());
        bytes memory second = _sweepMessage(MIN_SWEEP);
        bytes memory third = _sweepMessage(MIN_SWEEP);

        vm.selectFork(ethereum);
        _receive(first);
        _logGas("receiveMessage, router holds no USDC");
        _receive(second);
        _logGas("receiveMessage, router holds USDC");
        router.forward();
        _logGas("forward, recipient holds no USDC");
        _receive(third);
        router.forward();
        _logGas("forward, recipient holds USDC");
    }

    // -----------------------------------------------------------------
    // Helpers
    // -----------------------------------------------------------------

    /// @dev Logs the gas a transaction pays for, which is net of refunds.
    function _logGas(string memory what) internal {
        Vm.Gas memory gas = vm.lastFrameGas();
        assertGe(gas.gasRefunded, 0, "refund");
        emit log_named_uint(what, gas.gasTotalUsed - uint64(gas.gasRefunded));
    }

    /// @dev Enables two test attesters beside Circle's two. The deployed
    ///      threshold of 2 stays.
    function _enableTestAttesters() internal {
        ITransmitterAdmin transmitter = ITransmitterAdmin(TRANSMITTER);
        assertEq(transmitter.signatureThreshold(), 2, "deployed threshold");
        (address a, uint256 keyA) = makeAddrAndKey("test attester a");
        (address b, uint256 keyB) = makeAddrAndKey("test attester b");
        attesterKeys = [keyA, keyB];
        vm.startPrank(transmitter.attesterManager());
        transmitter.enableAttester(a);
        transmitter.enableAttester(b);
        vm.stopPrank();
    }

    function _newPool() internal returns (PaymentPoolBase) {
        bytes memory args = abi.encode(
            ARBITRUM_USDC, MESSENGER, router, ETHEREUM_DOMAIN, uint32(48 hours), 9000, uint64(0), MIN_SWEEP, pauser
        );
        return PaymentPoolBase(deployCode("PaymentPool.sol:PaymentPool", args));
    }

    /// @dev Mints real USDC through the token's own mint path.
    function _mint(IFiatToken usdc, address to, uint256 amount) internal {
        vm.prank(usdc.masterMinter());
        usdc.configureMinter(address(this), amount);
        usdc.mint(to, amount);
    }

    /// @dev Leaves a fee of `amount` in the pool: a payment pool of ten times
    ///      that, redeemed in full, of which the operator keeps nine tenths. The
    ///      owner signs its own vouchers.
    function _accrue(uint256 amount) internal {
        uint64 deposit = uint64(amount * 10);
        (address owner, uint256 ownerKey) = makeAddrAndKey("pool owner");
        _mint(ARBITRUM_USDC, owner, deposit);
        vm.startPrank(owner);
        ARBITRUM_USDC.approve(address(pool), deposit);
        bytes32 poolId = pool.openPool(deposit);
        vm.stopPrank();

        uint64 expiry = uint64(block.timestamp + 1 days);
        address operator = makeAddr("operator");
        PaymentPoolBase.PoolBatch[] memory batches = new PaymentPoolBase.PoolBatch[](1);
        batches[0].poolId = poolId;
        batches[0].capabilities = new PaymentPoolBase.CapabilityReg[](1);
        batches[0].vouchers = new PaymentPoolBase.LaneVoucher[](1);
        (bytes32 r, bytes32 vs) =
            _typedSig(ownerKey, abi.encode(pool.CAPABILITY_TYPEHASH(), owner, uint256(deposit), poolId, expiry));
        batches[0].capabilities[0] =
            PaymentPoolBase.CapabilityReg({ terms: (uint256(deposit) << 64) | expiry, r: r, vs: vs });
        (r, vs) = _typedSig(
            ownerKey, abi.encode(pool.VOUCHER_TYPEHASH(), poolId, operator, uint256(deposit), bytes32(0), uint256(0))
        );
        batches[0].vouchers[0] =
            PaymentPoolBase.LaneVoucher({ claim: uint256(deposit) << 72, r: r, vs: vs, preimage: bytes32(0) });

        uint256 fees = pool.unsweptFees();
        vm.prank(operator);
        assertEq(pool.redeemMany(batches), deposit, "redeemed");
        assertEq(pool.unsweptFees(), fees + amount, "fee accrued");
    }

    /// @dev An EIP-712 signature under the pool's domain, in EIP-2098 form.
    function _typedSig(uint256 key, bytes memory fields) internal view returns (bytes32 r, bytes32 vs) {
        bytes32 digest = keccak256(abi.encodePacked(hex"1901", pool.DOMAIN_SEPARATOR(), keccak256(fields)));
        uint8 v;
        bytes32 s;
        (v, r, s) = vm.sign(key, digest);
        vs = bytes32(uint256(s) | (uint256(v - 27) << 255));
    }

    /// @dev Sweeps as a stranger and returns the message the transmitter emits.
    function _sweep() internal returns (bytes memory) {
        vm.recordLogs();
        vm.prank(stranger);
        pool.sweep();
        return _sentMessage();
    }

    /// @dev An attestable message for a sweep of `amount`.
    function _sweepMessage(uint256 amount) internal returns (bytes memory) {
        _accrue(amount);
        return _finalize(_sweep());
    }

    function _sentMessage() internal view returns (bytes memory message) {
        Vm.Log[] memory logs = vm.getRecordedLogs();
        uint256 found = 0;
        for (uint256 i = 0; i < logs.length; i++) {
            if (logs[i].emitter == TRANSMITTER && logs[i].topics[0] == MESSAGE_SENT) {
                message = abi.decode(logs[i].data, (bytes));
                found++;
            }
        }
        assertEq(found, 1, "messages sent");
    }

    /// @dev Fills what Circle's attesters fill: a unique nonce and the executed
    ///      finality.
    function _finalize(bytes memory message) internal returns (bytes memory) {
        _write(message, NONCE, keccak256(abi.encode("test nonce", nextNonce++)));
        bytes4 finality = bytes4(uint32(2000));
        for (uint256 i = 0; i < 4; i++) {
            message[FINALITY_EXECUTED + i] = finality[i];
        }
        return message;
    }

    function _receive(bytes memory message) internal {
        bytes memory attestation = _attest(message);
        vm.prank(stranger);
        assertTrue(IMessageTransmitterV2(TRANSMITTER).receiveMessage(message, attestation));
    }

    function _attest(bytes memory message) internal view returns (bytes memory) {
        return _attestWith(message, attesterKeys[0], attesterKeys[1]);
    }

    /// @dev Two signatures over the raw message hash, in ascending order of
    ///      signer address, as the transmitter requires.
    function _attestWith(bytes memory message, uint256 keyA, uint256 keyB) internal pure returns (bytes memory) {
        if (vm.addr(keyA) > vm.addr(keyB)) (keyA, keyB) = (keyB, keyA);
        bytes32 digest = keccak256(message);
        return abi.encodePacked(_sign(keyA, digest), _sign(keyB, digest));
    }

    function _sign(uint256 key, bytes32 digest) internal pure returns (bytes memory) {
        (uint8 v, bytes32 r, bytes32 s) = vm.sign(key, digest);
        return abi.encodePacked(r, s, v);
    }

    function _word(address a) internal pure returns (bytes32) {
        return bytes32(uint256(uint160(a)));
    }

    function _read(bytes memory data, uint256 offset) internal pure returns (bytes32 word) {
        assembly ("memory-safe") {
            word := mload(add(add(data, 32), offset))
        }
    }

    function _write(bytes memory data, uint256 offset, bytes32 word) internal pure {
        assembly ("memory-safe") {
            mstore(add(add(data, 32), offset), word)
        }
    }
}
