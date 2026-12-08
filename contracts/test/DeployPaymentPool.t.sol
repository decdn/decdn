// SPDX-License-Identifier: MIT
pragma solidity 0.8.28;

import { Test } from "forge-std/Test.sol";
import { stdJson } from "forge-std/StdJson.sol";

import { DeployPaymentPool } from "../script/DeployPaymentPool.s.sol";
import { PaymentPool } from "../src/PaymentPool.sol";

/// @notice The payment-chain deploy: env plumbing, construction, and the
///         `deployments/<chainId>-payment.json` manifest.
contract DeployPaymentPoolTest is Test, DeployPaymentPool {
    using stdJson for string;

    // `vm.setEnv` is process-wide and suites run in parallel, so every env var
    // this suite shares with `DeployProtocolScriptTest` carries the same value.
    address internal constant TEST_USDC = address(0xa55D);
    address internal constant TEST_MESSENGER = address(0x8FE6);
    address internal constant TEST_RECEIVER = address(0xCAFE);
    address internal constant TEST_PAUSER = address(0xDEAD);
    uint256 internal constant CHAIN_ID = 31_337_698;

    function setUp() public {
        vm.setEnv("USDC_ADDRESS", vm.toString(TEST_USDC));
        vm.setEnv("CCTP_TOKEN_MESSENGER", vm.toString(TEST_MESSENGER));
        vm.setEnv("SWEEP_RECIPIENT", vm.toString(TEST_RECEIVER));
        vm.setEnv("PAUSER", vm.toString(TEST_PAUSER));
        vm.setEnv("FORCE_OVERWRITE_MANIFEST", "false");
    }

    function externalReadConfig() external view returns (PoolConfig memory) {
        return _readConfig();
    }

    function test_readConfig_appliesReferenceDefaults() public view {
        PoolConfig memory cfg = this.externalReadConfig();
        assertEq(address(cfg.usdc), TEST_USDC);
        assertEq(address(cfg.tokenMessenger), TEST_MESSENGER);
        assertEq(cfg.sweepRecipient, TEST_RECEIVER);
        assertEq(cfg.pauser, TEST_PAUSER);
        assertEq(cfg.sweepDomain, 0, "Ethereum domain");
        assertEq(cfg.disputeWindow, DEFAULT_DISPUTE_WINDOW);
        assertEq(cfg.operatorBps, DEFAULT_OPERATOR_BPS);
        assertEq(cfg.operatorBps, 9000, "operator keeps 90%, the sweep carries the 10% fee");
        assertEq(cfg.minDeposit, DEFAULT_MIN_DEPOSIT);
    }

    function test_deployAndManifest() public {
        PoolConfig memory cfg = this.externalReadConfig();
        PaymentPool pool = deploy(cfg);
        assertEq(pool.operatorBps(), 9000);
        assertEq(pool.sweepRecipient(), TEST_RECEIVER);

        vm.chainId(CHAIN_ID);
        string memory path = _manifestPath();
        if (vm.exists(path)) vm.removeFile(path);
        _writeManifest(cfg, pool, address(0xD0));

        string memory json = vm.readFile(path);
        assertEq(json.readAddress(".contracts.PaymentPool"), address(pool), "pool");
        assertEq(json.readAddress(".externalDeps.sweepRecipient"), TEST_RECEIVER, "recipient");
        assertEq(json.readAddress(".externalDeps.cctpTokenMessenger"), TEST_MESSENGER, "messenger");
        assertEq(json.readUint(".config.operatorBps"), 9000, "operatorBps");
        assertEq(json.readUint(".config.sweepDomain"), 0, "sweepDomain");
        assertEq(json.readUint(".chainId"), CHAIN_ID, "chainId");
        vm.removeFile(path);
    }

    // -----------------------------------------------------------------
    // _checkConfig
    // -----------------------------------------------------------------

    uint256 internal constant ARBITRUM_ONE = 42_161;
    address internal constant DEPLOYER = address(0xD0);

    function externalCheckConfig(PoolConfig memory cfg, address deployer, string memory govManifest) external view {
        _checkConfig(cfg, deployer, govManifest);
    }

    function _cfg() internal view returns (PoolConfig memory cfg) {
        cfg = this.externalReadConfig();
    }

    /// @dev A governance manifest under `./deployments` naming `receiver`.
    ///      Tests run in parallel, so each receiver gets its own file.
    function _govManifest(address receiver) internal returns (string memory path) {
        string memory id = vm.toString(receiver);
        path = string.concat("./deployments/test-gov-manifest-", id, ".json");
        string memory c = vm.serializeAddress(string.concat("gov-contracts-", id), "CctpSweepReceiver", receiver);
        vm.writeJson(vm.serializeString(string.concat("gov-root-", id), "contracts", c), path);
    }

    function test_checkConfig_testChainAcceptsDefaults() public view {
        this.externalCheckConfig(_cfg(), DEPLOYER, "");
    }

    function test_checkConfig_rejectsShortDisputeWindow() public {
        PoolConfig memory cfg = _cfg();
        cfg.disputeWindow = uint32(MIN_DISPUTE_WINDOW);
        vm.expectRevert(abi.encodeWithSelector(DisputeWindowTooShort.selector, MIN_DISPUTE_WINDOW, MIN_DISPUTE_WINDOW));
        this.externalCheckConfig(cfg, DEPLOYER, "");
        cfg.disputeWindow = 0;
        vm.expectRevert(abi.encodeWithSelector(DisputeWindowTooShort.selector, 0, MIN_DISPUTE_WINDOW));
        this.externalCheckConfig(cfg, DEPLOYER, "");
    }

    function test_checkConfig_rejectsWrongSweepRecipient() public {
        string memory path = _govManifest(address(0xBEEF));
        PoolConfig memory cfg = _cfg();
        vm.expectRevert(abi.encodeWithSelector(SweepRecipientMismatch.selector, TEST_RECEIVER, address(0xBEEF)));
        this.externalCheckConfig(cfg, DEPLOYER, path);
        vm.removeFile(path);
    }

    function test_checkConfig_productionChainNeedsManifest() public {
        PoolConfig memory cfg = _cfg();
        vm.chainId(ARBITRUM_ONE);
        vm.expectRevert(GovManifestRequired.selector);
        this.externalCheckConfig(cfg, DEPLOYER, "");
    }

    function test_checkConfig_productionChainRejectsDeployerPauser() public {
        string memory path = _govManifest(TEST_RECEIVER);
        vm.chainId(ARBITRUM_ONE);
        PoolConfig memory cfg = _cfg();
        cfg.pauser = DEPLOYER;
        vm.expectRevert(abi.encodeWithSelector(PauserIsDeployer.selector, DEPLOYER));
        this.externalCheckConfig(cfg, DEPLOYER, path);

        cfg.pauser = TEST_PAUSER;
        vm.expectRevert(abi.encodeWithSelector(PauserNotAContract.selector, TEST_PAUSER));
        this.externalCheckConfig(cfg, DEPLOYER, path);

        vm.etch(TEST_PAUSER, hex"00");
        this.externalCheckConfig(cfg, DEPLOYER, path);
        vm.removeFile(path);
    }
}
