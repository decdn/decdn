// SPDX-License-Identifier: MIT
pragma solidity 0.8.28;

import { Test } from "forge-std/Test.sol";
import { stdJson } from "forge-std/StdJson.sol";
import { TimelockController } from "@openzeppelin/contracts/governance/TimelockController.sol";

import { DeployProtocol } from "../script/DeployProtocol.s.sol";
import { BaseProtocolDeploy } from "../script/BaseProtocolDeploy.s.sol";
import { IERC20 } from "@openzeppelin/contracts/token/ERC20/IERC20.sol";
import { OperatorRegistry } from "../src/OperatorRegistry.sol";
import { FeeRouter } from "../src/FeeRouter.sol";
import { ContentBlacklist } from "../src/ContentBlacklist.sol";
import { PublisherRegistry } from "../src/PublisherRegistry.sol";
import { DecdnGovernor } from "../src/DecdnGovernor.sol";
import { CctpSweepReceiver } from "../src/CctpSweepReceiver.sol";
import { OriginAssignment } from "../src/OriginAssignment.sol";
import { ManualVettingPolicy } from "../src/ManualVettingPolicy.sol";
import { IEd25519Verifier } from "../src/interfaces/IEd25519Verifier.sol";

/// @dev The one `FeeRouter` read the manifest writer makes: the wired fee
///      recipient, recorded under `externalDeps.feeRecipient`.
contract StubFeeRouter {
    address public feeRecipient = address(0xFEE);
}

/// @title DeployProtocolScriptTest — covers the script-shaped behavior of
///        `DeployProtocol.s.sol` itself: env-var → `DeployConfig` plumbing and
///        the `deployments/<chainId>.json` manifest writer. The base-deploy
///        pipeline (phases 1-6, including the `_assertNoBackDoors` guard) is
///        covered separately in `DeployProtocol.t.sol` and the lifecycle
///        integration in `GovernanceLifecycle.t.sol`.
contract DeployProtocolScriptTest is Test, DeployProtocol {
    using stdJson for string;

    address internal constant TEST_USDC = address(0xa55D);
    // Manifest sentinel for the script-deployed verifier. `run()` deploys the
    // production `Ed25519Verifier` itself (#669), so `_readConfig` leaves
    // `cfg.ed25519Verifier` zero and the manifest writer is fed the deployed
    // address directly.
    address internal constant TEST_ED25519 = address(0xeD25);
    address internal constant TEST_MULTISIG = address(0xC0DE);
    address internal constant TEST_INITIAL_HOLDER = address(0xbEEF);
    address internal constant TEST_VETTER = address(0xDECAF);
    address internal constant TEST_TRANSMITTER = address(0xE737);
    address internal constant TEST_MESSENGER = address(0x8FE6);
    address internal constant TEST_FEE_RECIPIENT = address(0xFEE);

    // Test-only chain ids so manifest writes never collide with a real
    // `deployments/<realChain>.json`. Each test uses a distinct id to avoid
    // cross-test filesystem interference — `vm.serializeX` accumulates per
    // object key across the whole test process, so two tests writing the same
    // path can produce surprising merged content. Cleaned up via `vm.removeFile`.
    uint256 internal constant CHAIN_ID_WRITE = 31_337_694;
    uint256 internal constant CHAIN_ID_REVERT = 31_337_695;
    uint256 internal constant CHAIN_ID_OVERWRITE = 31_337_696;
    uint256 internal constant CHAIN_ID_RUN_GUARD = 31_337_697;

    // ADR 019 § Terms Acceptance — non-zero genesis terms hash the script
    // requires (OperatorRegistry rejects the zero sentinel).
    bytes32 internal constant TEST_TERMS_HASH = keccak256("decdn operator terms v1");
    // k = 1e-9: with the 1B genesis supply, 1 TOKEN per Mbps per epoch.
    uint256 internal constant TEST_LAUNCH_K = 1e9;

    function setUp() public {
        vm.setEnv("USDC_ADDRESS", vm.toString(TEST_USDC));
        vm.setEnv("CCTP_MESSAGE_TRANSMITTER", vm.toString(TEST_TRANSMITTER));
        vm.setEnv("CCTP_TOKEN_MESSENGER", vm.toString(TEST_MESSENGER));
        vm.setEnv("EMERGENCY_MULTISIG", vm.toString(TEST_MULTISIG));
        vm.setEnv("INITIAL_TOKEN_HOLDER", vm.toString(TEST_INITIAL_HOLDER));
        vm.setEnv("INITIAL_VETTER", vm.toString(TEST_VETTER));
        vm.setEnv("CURRENT_TERMS_HASH", vm.toString(TEST_TERMS_HASH));
        vm.setEnv("LAUNCH_K", vm.toString(TEST_LAUNCH_K));
        vm.setEnv("FEE_RECIPIENT", vm.toString(TEST_FEE_RECIPIENT));
        vm.setEnv("FORCE_OVERWRITE_MANIFEST", "false");
    }

    // External wrappers — `_readConfig`/`_writeManifest` are internal, but
    // `vm.expectRevert` only catches reverts at external-call boundaries.
    function externalReadConfig() external view returns (DeployConfig memory) {
        return _readConfig();
    }

    function externalWriteManifest(DeployConfig calldata cfg, Deployment calldata d) external {
        _writeManifest(cfg, d);
    }

    // _readConfig — defaults applied when optional env vars are unset, and
    // required vars round-trip from `vm.envAddress`.
    //
    // The override branch of `vm.envOr` is intentionally not tested here: env
    // vars set via `vm.setEnv` are process-wide and persist across tests, so
    // an override test would race with the parallel-running manifest tests.
    // The override path is a single `vm.envOr` call per field — a forge
    // cheatcode, not our code — so testing the defaults branch is sufficient
    // to prove the plumbing.

    function test_readConfig_appliesDefaultsForOptionalVars() public view {
        DeployConfig memory cfg = this.externalReadConfig();
        assertEq(address(cfg.usdc), TEST_USDC, "usdc");
        // `_readConfig` does not resolve the verifier — `run()` deploys it
        // in-broadcast (#669), so the config field is left zero here.
        assertEq(address(cfg.ed25519Verifier), address(0), "ed25519 resolved at deploy time");
        assertEq(cfg.emergencyMultisig, TEST_MULTISIG, "multisig");
        assertEq(cfg.initialTokenHolder, TEST_INITIAL_HOLDER, "holder");
        assertEq(cfg.initialVetter, TEST_VETTER, "initialVetter");
        assertEq(cfg.timelockDelay, DEFAULT_TIMELOCK_DELAY, "timelockDelay");
        assertEq(cfg.launchK, TEST_LAUNCH_K, "launchK");
        assertEq(cfg.feeRecipient, TEST_FEE_RECIPIENT, "feeRecipient");
        assertFalse(cfg.betaToken, "Token by default");
        assertEq(cfg.bootstrapMultisig, address(0), "bootstrapMultisig unset");
        assertEq(cfg.multiaddrUpdateCooldown, DEFAULT_MULTIADDR_UPDATE_COOLDOWN, "multiaddrCooldown");
        assertEq(cfg.maxMultiaddrSize, DEFAULT_MAX_MULTIADDR_SIZE, "maxMultiaddrSize");
        assertEq(cfg.currentTermsHash, TEST_TERMS_HASH, "currentTermsHash");
        // Epoch length is fixed (not env-tunable); the FeeRouter constructor
        // checks it matches OperatorRegistry.EPOCH_LENGTH.
        assertEq(uint256(cfg.feeRouterEpochLength), uint256(FEE_ROUTER_EPOCH_LENGTH), "epochLen");
        assertEq(uint256(cfg.feeRouterEpochLength), uint256(7 days), "epochLen is the registry epoch");
        assertEq(uint256(cfg.feeRouterWindowEpochs), uint256(DEFAULT_FEE_ROUTER_WINDOW_EPOCHS), "windowEpochs");

        // The delivery floor is hard-coded in the script, not env-driven.
        assertEq(cfg.feeRouterDeliveryFloor, LAUNCH_DELIVERY_FLOOR, "deliveryFloor");
        assertEq(address(cfg.cctpMessageTransmitter), TEST_TRANSMITTER, "transmitter");
        assertEq(cfg.cctpTokenMessenger, TEST_MESSENGER, "messenger");
    }

    /// A deploy with no genesis vetter is a governance deadlock (no one can vet a
    /// publisher, so nothing is served, so served-bytes voting never starts). The
    /// script refuses rather than ship it.
    function test_readConfig_requiresInitialVetter() public {
        vm.setEnv("INITIAL_VETTER", vm.toString(address(0)));
        vm.expectRevert(DeployProtocol.MissingInitialVetter.selector);
        this.externalReadConfig();
        // `vm.setEnv` is process-wide, so restore it for the other tests.
        vm.setEnv("INITIAL_VETTER", vm.toString(TEST_VETTER));
    }

    function test_readConfig_deployerIsTxOrigin() public {
        // Default forge sender (different from FORGE_DEFAULT_SENDER which is
        // the one we reject). Reading via the external wrapper makes `tx.origin`
        // = the forge test-runner's tx.origin, which is the DEFAULT_SENDER.
        // We override it via vm.prank to assert the field plumbing.
        address custom = address(0xC0FFEE);
        vm.startPrank(address(this), custom);
        DeployConfig memory cfg = this.externalReadConfig();
        vm.stopPrank();
        assertEq(cfg.deployer, custom, "deployer = tx.origin");
    }

    // -----------------------------------------------------------------
    // _writeManifest — file path, contents, overwrite guard
    // -----------------------------------------------------------------

    function _manifestPath(uint256 chainId) internal pure returns (string memory) {
        return string.concat("./deployments/", vm.toString(chainId), ".json");
    }

    function _cleanupManifest(uint256 chainId) internal {
        string memory path = _manifestPath(chainId);
        if (vm.exists(path)) {
            vm.removeFile(path);
        }
    }

    function _stubDeployment() internal returns (Deployment memory d) {
        // Fake addresses: the manifest writer records addresses and reads
        // only the router's fee recipient, so the router is a stub and every
        // other slot is a sentinel that makes mis-mapped reads obvious.
        d.token = IERC20(address(0x01));
        d.operatorRegistry = OperatorRegistry(address(0x02));
        d.router = FeeRouter(address(new StubFeeRouter()));
        d.blacklist = ContentBlacklist(address(0x05));
        d.registry = PublisherRegistry(address(0x06));
        d.timelock = TimelockController(payable(address(0x07)));
        d.governor = DecdnGovernor(payable(address(0x08)));
        d.sweepReceiver = CctpSweepReceiver(address(0x09));
        d.originAssignment = OriginAssignment(address(0x0B));
        d.vettingPolicy = ManualVettingPolicy(address(0x0C));
    }

    function test_writeManifest_writesAllAddresses() public {
        _cleanupManifest(CHAIN_ID_WRITE);
        DeployConfig memory cfg = this.externalReadConfig();
        // `run()` populates this from the in-broadcast deploy; mimic it so the
        // manifest writer has a non-zero verifier address to record.
        cfg.ed25519Verifier = IEd25519Verifier(TEST_ED25519);
        Deployment memory d = _stubDeployment();
        vm.chainId(CHAIN_ID_WRITE);

        this.externalWriteManifest(cfg, d);

        string memory json = vm.readFile(_manifestPath(CHAIN_ID_WRITE));
        assertEq(json.readAddress(".contracts.Token"), address(0x01), "Token");
        assertEq(json.readAddress(".contracts.OperatorRegistry"), address(0x02), "OperatorRegistry");
        assertEq(json.readAddress(".contracts.FeeRouter"), address(d.router), "FeeRouter");
        assertEq(json.readAddress(".contracts.ContentBlacklist"), address(0x05), "ContentBlacklist");
        assertEq(json.readAddress(".contracts.PublisherRegistry"), address(0x06), "PublisherRegistry");
        assertEq(json.readAddress(".contracts.TimelockController"), address(0x07), "Timelock");
        assertEq(json.readAddress(".contracts.DecdnGovernor"), address(0x08), "Governor");
        assertEq(json.readAddress(".contracts.CctpSweepReceiver"), address(0x09), "CctpSweepReceiver");
        assertFalse(vm.keyExistsJson(json, ".contracts.PaymentPool"), "no pool on the governance chain");
        assertEq(json.readAddress(".contracts.OriginAssignment"), address(0x0B), "OriginAssignment");
        assertEq(json.readAddress(".contracts.ManualVettingPolicy"), address(0x0C), "ManualVettingPolicy");
        // The verifier is script-deployed (#669), so it lives under `contracts`.
        assertEq(json.readAddress(".contracts.Ed25519Verifier"), TEST_ED25519, "ed25519");

        assertEq(json.readAddress(".externalDeps.usdc"), TEST_USDC, "usdc");
        assertEq(json.readAddress(".externalDeps.emergencyMultisig"), TEST_MULTISIG, "multisig");
        assertEq(json.readAddress(".externalDeps.cctpMessageTransmitter"), TEST_TRANSMITTER, "transmitter");
        assertEq(json.readAddress(".externalDeps.cctpTokenMessenger"), TEST_MESSENGER, "messenger");
        // The recipient as wired on the router, not as configured.
        assertEq(json.readAddress(".externalDeps.feeRecipient"), address(0xFEE), "feeRecipient");
        assertEq(json.readAddress(".externalDeps.bootstrapMultisig"), address(0), "bootstrapMultisig");

        assertEq(json.readUint(".chainId"), CHAIN_ID_WRITE, "chainId");
        assertEq(json.readAddress(".deployer"), cfg.deployer, "deployer");
        assertEq(json.readUint(".deployBlock"), block.number, "deployBlock");
        assertEq(json.readUint(".config.timelockDelay"), DEFAULT_TIMELOCK_DELAY, "timelockDelay");
        assertEq(json.readUint(".config.launchK"), TEST_LAUNCH_K, "launchK");
        assertFalse(json.readBool(".config.betaToken"), "betaToken");
        assertEq(json.readUint(".config.feeRouterDeliveryFloor"), LAUNCH_DELIVERY_FLOOR, "deliveryFloor");
        assertEq(json.readUint(".config.feeRouterWindowEpochs"), DEFAULT_FEE_ROUTER_WINDOW_EPOCHS, "windowEpochs");
        assertFalse(vm.keyExistsJson(json, ".config.minBond"), "no minBond");
        assertFalse(vm.keyExistsJson(json, ".config.feeRouterRebateBps"), "no rebate");

        _cleanupManifest(CHAIN_ID_WRITE);
    }

    function test_writeManifest_revertsOnExistingFile() public {
        _cleanupManifest(CHAIN_ID_REVERT);
        DeployConfig memory cfg = this.externalReadConfig();
        Deployment memory d = _stubDeployment();
        vm.chainId(CHAIN_ID_REVERT);

        // Seed the manifest file via `vm.writeFile` directly. Using a prior
        // `_writeManifest` (internal or external) call to seed it doesn't
        // work because forge's call-frame filesystem snapshot doesn't include
        // the just-written file when `vm.exists` is queried inside the
        // expectRevert sub-call. `vm.writeFile` from the test-function frame
        // is committed before any sub-call begins.
        vm.writeFile(_manifestPath(CHAIN_ID_REVERT), "{}");

        vm.expectRevert(
            abi.encodeWithSelector(DeployProtocol.ManifestAlreadyExists.selector, _manifestPath(CHAIN_ID_REVERT))
        );
        this.externalWriteManifest(cfg, d);

        _cleanupManifest(CHAIN_ID_REVERT);
    }

    function test_writeManifest_overwritesWhenForced() public {
        _cleanupManifest(CHAIN_ID_OVERWRITE);
        DeployConfig memory cfg = this.externalReadConfig();
        Deployment memory d = _stubDeployment();
        vm.chainId(CHAIN_ID_OVERWRITE);

        // Internal first-write so the file is observable to the second call;
        // see comment in `test_writeManifest_revertsOnExistingFile`.
        _writeManifest(cfg, d);

        vm.setEnv("FORCE_OVERWRITE_MANIFEST", "true");
        // Overwrite with a different deployment to prove the file was rewritten.
        d.token = IERC20(address(0xAA));
        _writeManifest(cfg, d);

        string memory json = vm.readFile(_manifestPath(CHAIN_ID_OVERWRITE));
        assertEq(json.readAddress(".contracts.Token"), address(0xAA), "Token overwritten");

        vm.setEnv("FORCE_OVERWRITE_MANIFEST", "false");
        _cleanupManifest(CHAIN_ID_OVERWRITE);
    }

    // -----------------------------------------------------------------
    // run() — top-level guard
    // -----------------------------------------------------------------

    function test_run_revertsIfDeployerIsForgeDefaultSender() public {
        // Forge's DEFAULT_SENDER (`0x1804…`) is the tx.origin when `--sender`
        // is omitted. The script must reject this to prevent broadcasting
        // from an EOA the operator did not intentionally choose.
        vm.startPrank(address(this), FORGE_DEFAULT_SENDER);
        vm.expectRevert(
            abi.encodeWithSelector(DeployProtocol.DeployerIsForgeDefaultSender.selector, FORGE_DEFAULT_SENDER)
        );
        this.run();
        vm.stopPrank();
    }

    function test_run_abortsBeforeBroadcastWhenManifestExists() public {
        // The manifest-overwrite guard must fire BEFORE `vm.startBroadcast`, so a
        // stale manifest aborts the run without an irreversible on-chain deploy +
        // governance handoff that would then leave the addresses unrecorded. We
        // pre-create a manifest and assert `run()` reverts at the writability
        // check (reached before broadcast, so no prank/broadcast conflict).
        vm.chainId(CHAIN_ID_RUN_GUARD);
        string memory path = _manifestPath(CHAIN_ID_RUN_GUARD);
        vm.writeFile(path, "{}");
        // tx.origin must be a non-default sender or the forge-default guard trips
        // first; the prank is consumed before `startBroadcast` is ever reached.
        vm.startPrank(address(this), address(0xCAFE));
        vm.expectRevert(abi.encodeWithSelector(DeployProtocol.ManifestAlreadyExists.selector, path));
        this.run();
        vm.stopPrank();
        _cleanupManifest(CHAIN_ID_RUN_GUARD);
    }
}
