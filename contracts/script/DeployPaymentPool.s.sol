// SPDX-License-Identifier: MIT
pragma solidity 0.8.28;

import { Script, console2 } from "forge-std/Script.sol";
import { IERC20 } from "@openzeppelin/contracts/token/ERC20/IERC20.sol";

import { PaymentPool } from "../src/PaymentPool.sol";
import { ITokenMessengerV2 } from "../src/interfaces/ICctpV2.sol";

/// @notice The getter of Circle's `TokenMessengerV2` that names its
///         `MessageTransmitterV2`.
interface ILocalMessageTransmitter {
    function localMessageTransmitter() external view returns (address);
}

/// @notice The getter of Circle's `MessageTransmitterV2` that names the CCTP
///         domain of its chain.
interface ILocalDomain {
    function localDomain() external view returns (uint32);
}

/// @title DeployPaymentPool — the payment-chain deploy (ADR 016 § Deployment Tiers)
/// @notice Deploys one CCTP V2 `PaymentPool` on a payment chain and writes
///         `deployments/<chainId>-payment.json`. The pool has no admin and no
///         roles, so there is no handoff: every parameter below is fixed for the
///         contract's life.
///
///         Required env vars:
///           - `USDC_ADDRESS`          — native USDC on this chain
///           - `CCTP_TOKEN_MESSENGER`  — this chain's CCTP V2 `TokenMessengerV2`
///           - `SWEEP_RECIPIENT`       — the governance-chain `FeeRouter`
///           - `PAUSER`                — the emergency multisig on this chain
///
///         Optional env vars (reference deployment values):
///           - `SWEEP_DOMAIN`          (default 0, Ethereum's CCTP domain)
///           - `DISPUTE_WINDOW`        (default 48h; must exceed this chain's
///                                       censorship window, ADR 003)
///           - `OPERATOR_BPS`          (default 9000: the operator keeps 90%
///                                       and the sweep carries the 10% fee)
///           - `MIN_DEPOSIT`           (default 0, the dormant Sybil floor)
///           - `MIN_SWEEP`             (default 25 USDC: the fee total one
///                                       sweep needs, ADR 016). In USDC base
///                                       units: 25 USDC is 25000000
///           - `GOV_MANIFEST`          — path under `./deployments` to the
///                                       governance chain's `DeployProtocol`
///                                       manifest. Required on a production
///                                       payment chain, which is every chain
///                                       `_isTestChain` does not list. On
///                                       a test chain without it, the script
///                                       logs that it did not check
///                                       `SWEEP_RECIPIENT` and
///                                       `SWEEP_DOMAIN`.
///
///         Every parameter is immutable, so the script checks the values no
///         later call can repair:
///           - `DISPUTE_WINDOW` is above 24 hours, the Arbitrum
///             forced-inclusion delay (ADR 003 § L2 sequencer censorship).
///           - Whenever `GOV_MANIFEST` is set, its `chainId` is 1 for a
///             production payment chain and not 1 for a test chain,
///             `SWEEP_RECIPIENT` equals its `FeeRouter`, and
///             `SWEEP_DOMAIN` is 0 for a suite on Ethereum or Ethereum
///             Sepolia. The script knows no domain for another governance
///             chain and does not check it.
///           - `SWEEP_DOMAIN` is not this chain's own CCTP domain, which the
///             script reads from `CCTP_TOKEN_MESSENGER`: CCTP refuses a burn
///             to its own chain. A messenger that names no domain is refused,
///             except on a local anvil chain, where the script does not check
///             this. `LoopbackCctp` plays both sides of one chain there.
///           - `MIN_SWEEP` is at most 1,000 USDC. A value in the wrong unit
///             could put the minimum out of reach of every fee total.
///           - On a production payment chain, `PAUSER` is a contract and
///             not the deployer.
contract DeployPaymentPool is Script {
    uint256 internal constant DEFAULT_DISPUTE_WINDOW = 48 hours;
    /// @dev `DISPUTE_WINDOW` must be above this.
    uint256 internal constant MIN_DISPUTE_WINDOW = 24 hours;
    uint256 internal constant DEFAULT_OPERATOR_BPS = 9000;
    uint256 internal constant DEFAULT_MIN_DEPOSIT = 0;
    uint256 internal constant DEFAULT_MIN_SWEEP = 25e6;
    /// @dev `MIN_SWEEP` must be at most this: 1,000 USDC.
    uint256 internal constant MAX_MIN_SWEEP = 1000e6;
    /// @dev Chain ids of the two Ethereum networks, and their CCTP domain.
    uint256 internal constant ETHEREUM = 1;
    uint256 internal constant ETHEREUM_SEPOLIA = 11_155_111;
    uint32 internal constant ETHEREUM_DOMAIN = 0;

    /// @dev forge's default `tx.origin` when `--sender` is omitted.
    address internal constant FORGE_DEFAULT_SENDER = 0x1804c8AB1F12E6bbf3894d4083f33e07309d1f38;

    /// @notice The pool parameters, read from env.
    struct PoolConfig {
        IERC20 usdc;
        ITokenMessengerV2 tokenMessenger;
        address sweepRecipient;
        uint32 sweepDomain;
        uint32 disputeWindow;
        uint256 operatorBps;
        uint64 minDeposit;
        uint256 minSweep;
        address pauser;
    }

    /// @notice A manifest for this chain exists and `FORCE_OVERWRITE_MANIFEST`
    ///         is unset.
    error ManifestAlreadyExists(string path);
    /// @notice `--sender` was omitted.
    error DeployerIsForgeDefaultSender(address sender);
    /// @notice A `uint64` or `uint32` env var does not fit its field.
    error ParamOverflows(string field, uint256 provided);
    /// @notice `DISPUTE_WINDOW` is at or below `MIN_DISPUTE_WINDOW`.
    error DisputeWindowTooShort(uint256 window, uint256 floor);
    /// @notice `MIN_SWEEP` is above `MAX_MIN_SWEEP`. `detail` names the value
    ///         in USDC and the unit the variable takes.
    error MinSweepTooHigh(string detail);
    /// @notice `SWEEP_RECIPIENT` is not the governance chain's `FeeRouter`.
    error SweepRecipientMismatch(address provided, address router);
    /// @notice `GOV_MANIFEST` is of a suite this payment chain must not sweep
    ///         to: off Ethereum for a production chain, or on Ethereum for a
    ///         test chain.
    error GovChainMismatch(uint256 govChainId, uint256 paymentChainId);
    /// @notice `SWEEP_DOMAIN` is not the CCTP domain of the governance chain.
    error SweepDomainMismatch(uint32 provided, uint32 expected, uint256 govChainId);
    /// @notice `SWEEP_DOMAIN` is this chain's own CCTP domain. CCTP refuses a
    ///         burn to it, so the pool could never sweep.
    error SweepToLocalDomain(uint32 domain);
    /// @notice `CCTP_TOKEN_MESSENGER` names no CCTP domain for this chain, so it
    ///         is not Circle's `TokenMessengerV2`.
    error LocalDomainUnreadable(address tokenMessenger);
    /// @notice `GOV_MANIFEST` is unset off the test chains.
    error GovManifestRequired();
    /// @notice Off the test chains, `PAUSER` is the deployer.
    error PauserIsDeployer(address pauser);
    /// @notice Off the test chains, `PAUSER` has no code.
    error PauserNotAContract(address pauser);

    function run() external returns (PaymentPool pool) {
        PoolConfig memory cfg = _readConfig();
        // solhint-disable-next-line avoid-tx-origin
        address deployer = tx.origin;
        if (deployer == FORGE_DEFAULT_SENDER) revert DeployerIsForgeDefaultSender(deployer);
        string memory warning = _checkConfig(cfg, deployer, vm.envOr("GOV_MANIFEST", string("")));
        // solhint-disable-next-line no-console
        if (bytes(warning).length != 0) console2.log(warning);
        _assertManifestWritable();

        vm.startBroadcast(deployer);
        pool = deploy(cfg);
        vm.stopBroadcast();

        _writeManifest(cfg, pool, deployer);
        // solhint-disable no-console
        console2.log("PaymentPool:", address(pool));
        // solhint-enable no-console
    }

    /// @notice Construct the pool from `cfg`. The constructor rejects zero
    ///         addresses, an `operatorBps` above 10000 and a zero `minSweep`.
    function deploy(PoolConfig memory cfg) public returns (PaymentPool) {
        return new PaymentPool({
            usdc_: cfg.usdc,
            tokenMessenger_: cfg.tokenMessenger,
            sweepRecipient_: cfg.sweepRecipient,
            sweepDomain_: cfg.sweepDomain,
            disputeWindow_: cfg.disputeWindow,
            operatorBps_: cfg.operatorBps,
            minDeposit_: cfg.minDeposit,
            minSweep_: cfg.minSweep,
            pauser_: cfg.pauser
        });
    }

    function _readConfig() internal view returns (PoolConfig memory cfg) {
        cfg.usdc = IERC20(vm.envAddress("USDC_ADDRESS"));
        cfg.tokenMessenger = ITokenMessengerV2(vm.envAddress("CCTP_TOKEN_MESSENGER"));
        cfg.sweepRecipient = vm.envAddress("SWEEP_RECIPIENT");
        cfg.pauser = vm.envAddress("PAUSER");
        uint256 domain = vm.envOr("SWEEP_DOMAIN", uint256(0));
        if (domain > type(uint32).max) revert ParamOverflows("SWEEP_DOMAIN", domain);
        cfg.sweepDomain = uint32(domain);
        uint256 window = vm.envOr("DISPUTE_WINDOW", DEFAULT_DISPUTE_WINDOW);
        if (window > type(uint32).max) revert ParamOverflows("DISPUTE_WINDOW", window);
        cfg.disputeWindow = uint32(window);
        cfg.operatorBps = vm.envOr("OPERATOR_BPS", DEFAULT_OPERATOR_BPS);
        cfg.minDeposit = _u64("MIN_DEPOSIT", vm.envOr("MIN_DEPOSIT", DEFAULT_MIN_DEPOSIT));
        cfg.minSweep = vm.envOr("MIN_SWEEP", DEFAULT_MIN_SWEEP);
    }

    /// @notice Reject the immutable values no later call can repair. See the
    ///         contract NatSpec for the rules.
    /// @return warning What the script did not check, empty when nothing.
    function _checkConfig(PoolConfig memory cfg, address deployer, string memory govManifest)
        internal
        view
        returns (string memory warning)
    {
        if (cfg.disputeWindow <= MIN_DISPUTE_WINDOW) {
            revert DisputeWindowTooShort(cfg.disputeWindow, MIN_DISPUTE_WINDOW);
        }
        if (cfg.minSweep > MAX_MIN_SWEEP) {
            revert MinSweepTooHigh(string.concat(
                    "MIN_SWEEP is ",
                    _usdcText(cfg.minSweep),
                    " USDC, above the limit of ",
                    _usdcText(MAX_MIN_SWEEP),
                    " USDC. Set it in USDC base units: 1 USDC is 1000000."
                ));
        }
        bool testChain = _isTestChain(block.chainid);
        if (bytes(govManifest).length != 0) {
            string memory json = vm.readFile(govManifest);
            uint256 govChainId = vm.parseJsonUint(json, ".chainId");
            if (testChain == (govChainId == ETHEREUM)) revert GovChainMismatch(govChainId, block.chainid);
            address router = vm.parseJsonAddress(json, ".contracts.FeeRouter");
            if (cfg.sweepRecipient != router) revert SweepRecipientMismatch(cfg.sweepRecipient, router);
            bool ethereum = govChainId == ETHEREUM || govChainId == ETHEREUM_SEPOLIA;
            if (ethereum && cfg.sweepDomain != ETHEREUM_DOMAIN) {
                revert SweepDomainMismatch(cfg.sweepDomain, ETHEREUM_DOMAIN, govChainId);
            }
        } else if (!testChain) {
            revert GovManifestRequired();
        } else {
            warning = string.concat(
                "WARNING: GOV_MANIFEST is unset, so SWEEP_RECIPIENT ",
                vm.toString(cfg.sweepRecipient),
                " and SWEEP_DOMAIN ",
                vm.toString(cfg.sweepDomain),
                " are not checked against the governance chain. ",
                "USDC swept to a wrong address or a wrong chain is lost."
            );
        }
        (bool read, uint32 localDomain) = _localDomain(address(cfg.tokenMessenger));
        if (read) {
            if (cfg.sweepDomain == localDomain) revert SweepToLocalDomain(localDomain);
        } else if (!_isLocalChain(block.chainid)) {
            revert LocalDomainUnreadable(address(cfg.tokenMessenger));
        }
        if (!testChain) {
            if (cfg.pauser == deployer) revert PauserIsDeployer(cfg.pauser);
            if (cfg.pauser.code.length == 0) revert PauserNotAContract(cfg.pauser);
        }
    }

    /// @dev This chain's CCTP domain as Circle's `TokenMessengerV2` at
    ///      `messenger` gives it. `read` is false when `messenger`, or the
    ///      transmitter it names, does not answer.
    function _localDomain(address messenger) internal view returns (bool read, uint32 domain) {
        bytes memory ret;
        (read, ret) = messenger.staticcall(abi.encodeCall(ILocalMessageTransmitter.localMessageTransmitter, ()));
        if (!read || ret.length != 32) return (false, 0);
        (read, ret) = abi.decode(ret, (address)).staticcall(abi.encodeCall(ILocalDomain.localDomain, ()));
        if (!read || ret.length != 32) return (false, 0);
        return (true, abi.decode(ret, (uint32)));
    }

    /// @dev The chains where a deploy may seat the deployer as pauser and skip
    ///      the governance manifest. A chain that is not listed here is a
    ///      production chain, so a new one gets every check until it is added.
    function _isTestChain(uint256 chainId) internal pure returns (bool) {
        return _isLocalChain(chainId) || chainId == ETHEREUM_SEPOLIA || chainId == 421_614 // Arbitrum Sepolia
            || chainId == 84_532 // Base Sepolia
            || chainId == 11_155_420 // OP Sepolia
            || chainId == 43_113 // Avalanche Fuji
            || chainId == 59_141 // Linea Sepolia
            || chainId == 80_002 // Polygon Amoy
            || chainId == 1301; // Unichain Sepolia
    }

    /// @dev The ids of the local anvil chains: `dev-deploy.sh`'s, those of the
    ///      two `crates/node` anvil suites, and the `crates/e2e` fixture's.
    function _isLocalChain(uint256 chainId) internal pure returns (bool) {
        return chainId == 31_337 || chainId == 31_337_690 || chainId == 31_337_691 || chainId == 31_337_690_000;
    }

    /// @dev `amount` base units as USDC with six decimals.
    function _usdcText(uint256 amount) internal pure returns (string memory) {
        // The leading 1 keeps the fraction's zeros; the point replaces it.
        bytes memory fraction = bytes(vm.toString(1e6 + amount % 1e6));
        fraction[0] = ".";
        return string.concat(vm.toString(amount / 1e6), string(fraction));
    }

    function _u64(string memory field, uint256 value) internal pure returns (uint64) {
        if (value > type(uint64).max) revert ParamOverflows(field, value);
        return uint64(value);
    }

    function _manifestPath() internal view returns (string memory) {
        return string.concat("./deployments/", vm.toString(block.chainid), "-payment.json");
    }

    function _assertManifestWritable() internal view {
        string memory path = _manifestPath();
        if (vm.exists(path) && !vm.envOr("FORCE_OVERWRITE_MANIFEST", false)) {
            revert ManifestAlreadyExists(path);
        }
    }

    function _writeManifest(PoolConfig memory cfg, PaymentPool pool, address deployer) internal {
        string memory contracts = "contracts";
        string memory contractsJson = vm.serializeAddress(contracts, "PaymentPool", address(pool));

        string memory deps = "externalDeps";
        vm.serializeAddress(deps, "cctpTokenMessenger", address(cfg.tokenMessenger));
        vm.serializeAddress(deps, "pauser", cfg.pauser);
        vm.serializeAddress(deps, "sweepRecipient", cfg.sweepRecipient);
        string memory depsJson = vm.serializeAddress(deps, "usdc", address(cfg.usdc));

        string memory params = "config";
        vm.serializeUint(params, "disputeWindow", cfg.disputeWindow);
        vm.serializeUint(params, "minDeposit", cfg.minDeposit);
        vm.serializeUint(params, "minSweep", cfg.minSweep);
        vm.serializeUint(params, "operatorBps", cfg.operatorBps);
        string memory paramsJson = vm.serializeUint(params, "sweepDomain", cfg.sweepDomain);

        string memory root = "manifest";
        vm.serializeUint(root, "chainId", block.chainid);
        vm.serializeUint(root, "deployBlock", block.number);
        vm.serializeAddress(root, "deployer", deployer);
        vm.serializeString(root, "contracts", contractsJson);
        vm.serializeString(root, "externalDeps", depsJson);
        string memory rootJson = vm.serializeString(root, "config", paramsJson);

        vm.writeJson(rootJson, _manifestPath());
    }
}
