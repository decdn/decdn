// SPDX-License-Identifier: MIT
pragma solidity 0.8.28;

import { Test } from "forge-std/Test.sol";
import { stdJson } from "forge-std/StdJson.sol";

import { DeployPaymentPool } from "../script/DeployPaymentPool.s.sol";
import { PaymentPool } from "../src/PaymentPool.sol";
import { ITokenMessengerV2 } from "../src/interfaces/ICctpV2.sol";
import { MockTokenMessengerV2 } from "./mocks/MockCctp.sol";

/// @notice The payment-chain deploy: env plumbing, construction, and the
///         `deployments/<chainId>-payment.json` manifest.
contract DeployPaymentPoolTest is Test, DeployPaymentPool {
    using stdJson for string;

    // `vm.setEnv` is process-wide and suites run in parallel, so every env var
    // this suite shares with `DeployProtocolScriptTest` carries the same value.
    address internal constant TEST_USDC = address(0xa55D);
    address internal constant TEST_MESSENGER = address(0x8FE6);
    address internal constant TEST_ROUTER = address(0xCAFE);
    address internal constant TEST_PAUSER = address(0xDEAD);
    uint256 internal constant CHAIN_ID = 31_337_698;

    function setUp() public {
        vm.setEnv("USDC_ADDRESS", vm.toString(TEST_USDC));
        vm.setEnv("CCTP_TOKEN_MESSENGER", vm.toString(TEST_MESSENGER));
        vm.setEnv("SWEEP_RECIPIENT", vm.toString(TEST_ROUTER));
        vm.setEnv("PAUSER", vm.toString(TEST_PAUSER));
        vm.setEnv("FORCE_OVERWRITE_MANIFEST", "false");
        _mockLocalDomain(6); // Base: no test sweeps to it
    }

    /// @dev Makes `TEST_MESSENGER` answer as the `TokenMessengerV2` of a chain
    ///      with CCTP domain `domain`.
    function _mockLocalDomain(uint32 domain) internal {
        address transmitter = address(0xE737);
        vm.mockCall(TEST_MESSENGER, abi.encodeWithSignature("localMessageTransmitter()"), abi.encode(transmitter));
        vm.mockCall(transmitter, abi.encodeWithSignature("localDomain()"), abi.encode(domain));
    }

    function externalReadConfig() external view returns (PoolConfig memory) {
        return _readConfig();
    }

    function test_readConfig_appliesReferenceDefaults() public {
        PoolConfig memory cfg = this.externalReadConfig();
        assertEq(address(cfg.usdc), TEST_USDC);
        assertEq(address(cfg.tokenMessenger), TEST_MESSENGER);
        assertEq(cfg.sweepRecipient, TEST_ROUTER);
        assertEq(cfg.pauser, TEST_PAUSER);
        assertEq(cfg.sweepDomain, 0, "Ethereum domain");
        assertEq(cfg.disputeWindow, DEFAULT_DISPUTE_WINDOW);
        assertEq(cfg.operatorBps, DEFAULT_OPERATOR_BPS);
        assertEq(cfg.operatorBps, 9000, "operator keeps 90%, the sweep carries the 10% fee");
        assertEq(cfg.minDeposit, DEFAULT_MIN_DEPOSIT);
        assertEq(cfg.minSweep, 25e6, "a sweep needs 25 USDC");

        // In this test, because the variable is process-wide: no other test
        // reads the value.
        vm.setEnv("MIN_SWEEP", "1000000");
        assertEq(this.externalReadConfig().minSweep, 1e6, "the env sets the minimum");
        vm.setEnv("MIN_SWEEP", vm.toString(DEFAULT_MIN_SWEEP));
    }

    function test_deployAndManifest() public {
        PoolConfig memory cfg = this.externalReadConfig();
        cfg.minSweep = 1e6;
        PaymentPool pool = deploy(cfg);
        assertEq(pool.operatorBps(), 9000);
        assertEq(pool.MIN_SWEEP(), 1e6);
        assertEq(pool.sweepRecipient(), TEST_ROUTER);

        vm.chainId(CHAIN_ID);
        string memory path = _manifestPath();
        if (vm.exists(path)) vm.removeFile(path);
        _writeManifest(cfg, pool, address(0xD0));

        string memory json = vm.readFile(path);
        assertEq(json.readAddress(".contracts.PaymentPool"), address(pool), "pool");
        assertEq(json.readAddress(".externalDeps.sweepRecipient"), TEST_ROUTER, "recipient");
        assertEq(json.readAddress(".externalDeps.cctpTokenMessenger"), TEST_MESSENGER, "messenger");
        assertEq(json.readUint(".config.operatorBps"), 9000, "operatorBps");
        assertEq(json.readUint(".config.minSweep"), 1e6, "minSweep");
        assertEq(json.readUint(".config.sweepDomain"), 0, "sweepDomain");
        assertEq(json.readUint(".chainId"), CHAIN_ID, "chainId");
        vm.removeFile(path);
    }

    // -----------------------------------------------------------------
    // _checkConfig
    // -----------------------------------------------------------------

    uint256 internal constant ARBITRUM_ONE = 42_161;
    uint256 internal constant ARBITRUM_SEPOLIA = 421_614;
    address internal constant DEPLOYER = address(0xD0);

    function externalCheckConfig(PoolConfig memory cfg, address deployer, string memory govManifest)
        external
        view
        returns (string memory)
    {
        return _checkConfig(cfg, deployer, govManifest);
    }

    function _cfg() internal view returns (PoolConfig memory cfg) {
        cfg = this.externalReadConfig();
    }

    /// @dev A config that sweeps to `router`.
    function _cfgFor(address router) internal view returns (PoolConfig memory cfg) {
        cfg = _cfg();
        cfg.sweepRecipient = router;
    }

    /// @dev The manifest under `./deployments` of a governance suite on
    ///      `govChainId` with `router`. Tests run in parallel, so each test
    ///      names its own router and gets its own file.
    function _govManifest(address router, uint256 govChainId) internal returns (string memory path) {
        string memory id = vm.toString(router);
        path = string.concat("./deployments/test-gov-manifest-", id, ".json");
        string memory root = string.concat("gov-root-", id);
        string memory c = vm.serializeAddress(string.concat("gov-contracts-", id), "FeeRouter", router);
        vm.serializeUint(root, "chainId", govChainId);
        vm.writeJson(vm.serializeString(root, "contracts", c), path);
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
        string memory path = _govManifest(address(0xBEEF), ETHEREUM_SEPOLIA);
        PoolConfig memory cfg = _cfg();
        vm.expectRevert(abi.encodeWithSelector(SweepRecipientMismatch.selector, TEST_ROUTER, address(0xBEEF)));
        this.externalCheckConfig(cfg, DEPLOYER, path);
        vm.removeFile(path);
    }

    /// The governance suite and the pool sit on different chains: the pool on
    /// Arbitrum Sepolia sweeps to the router in Ethereum Sepolia's manifest.
    function test_checkConfig_acceptsTheRouterOfAnotherChain() public {
        address router = address(0x5E9011A);
        string memory path = _govManifest(router, ETHEREUM_SEPOLIA);
        vm.chainId(ARBITRUM_SEPOLIA);
        PoolConfig memory cfg = _cfg();
        vm.expectRevert(abi.encodeWithSelector(SweepRecipientMismatch.selector, TEST_ROUTER, router));
        this.externalCheckConfig(cfg, DEPLOYER, path);
        cfg.sweepRecipient = router;
        assertEq(this.externalCheckConfig(cfg, DEPLOYER, path), "", "a checked recipient needs no warning");
        vm.removeFile(path);
    }

    /// Without a governance manifest, a test-chain deploy goes on and names the
    /// recipient and the domain it could not check.
    function test_checkConfig_warnsOfAnUncheckedRecipientAndDomain() public view {
        PoolConfig memory cfg = _cfg();
        cfg.sweepDomain = 7;
        assertEq(
            this.externalCheckConfig(cfg, DEPLOYER, ""),
            string.concat(
                "WARNING: GOV_MANIFEST is unset, so SWEEP_RECIPIENT ",
                vm.toString(TEST_ROUTER),
                " and SWEEP_DOMAIN 7 are not checked against the governance chain. "
                "USDC swept to a wrong address or a wrong chain is lost."
            )
        );
    }

    function test_checkConfig_boundsMinSweep() public {
        PoolConfig memory cfg = _cfg();
        cfg.minSweep = 1_000_000_000;
        this.externalCheckConfig(cfg, DEPLOYER, "");

        cfg.minSweep = 1_000_000_001;
        vm.expectRevert(
            abi.encodeWithSelector(
                MinSweepTooHigh.selector,
                "MIN_SWEEP is 1000.000001 USDC, above the limit of 1000.000000 USDC. "
                "Set it in USDC base units: 1 USDC is 1000000."
            )
        );
        this.externalCheckConfig(cfg, DEPLOYER, "");
    }

    /// A pool on a production chain sweeps to Ethereum mainnet, so it refuses
    /// the manifest of a testnet suite.
    function test_checkConfig_productionChainNeedsTheMainnetManifest() public {
        vm.chainId(ARBITRUM_ONE);
        vm.etch(TEST_PAUSER, hex"00");

        address testnet = address(0x6001);
        string memory path = _govManifest(testnet, ETHEREUM_SEPOLIA);
        PoolConfig memory cfg = _cfgFor(testnet);
        vm.expectRevert(abi.encodeWithSelector(GovChainMismatch.selector, ETHEREUM_SEPOLIA, ARBITRUM_ONE));
        this.externalCheckConfig(cfg, DEPLOYER, path);
        vm.removeFile(path);

        address mainnet = address(0x6002);
        path = _govManifest(mainnet, ETHEREUM);
        assertEq(this.externalCheckConfig(_cfgFor(mainnet), DEPLOYER, path), "");
        vm.removeFile(path);
    }

    /// A pool on a test chain refuses the mainnet manifest. Any other
    /// governance chain is accepted.
    function test_checkConfig_testChainRejectsTheMainnetManifest() public {
        vm.chainId(ARBITRUM_SEPOLIA);

        address mainnet = address(0x6003);
        string memory path = _govManifest(mainnet, ETHEREUM);
        PoolConfig memory cfg = _cfgFor(mainnet);
        vm.expectRevert(abi.encodeWithSelector(GovChainMismatch.selector, ETHEREUM, ARBITRUM_SEPOLIA));
        this.externalCheckConfig(cfg, DEPLOYER, path);
        vm.removeFile(path);

        address sepolia = address(0x6004);
        path = _govManifest(sepolia, ETHEREUM_SEPOLIA);
        assertEq(this.externalCheckConfig(_cfgFor(sepolia), DEPLOYER, path), "");
        vm.removeFile(path);
    }

    /// Ethereum and Ethereum Sepolia are CCTP domain 0. The script knows no
    /// domain for another governance chain, so it accepts any.
    function test_checkConfig_checksTheDomainOfAnEthereumSuite() public {
        vm.etch(TEST_PAUSER, hex"00");

        vm.chainId(ARBITRUM_ONE);
        _checkDomain(address(0x6005), ETHEREUM);
        vm.chainId(ARBITRUM_SEPOLIA);
        _checkDomain(address(0x6006), ETHEREUM_SEPOLIA);

        address local = address(0x6007);
        string memory path = _govManifest(local, 31_337);
        PoolConfig memory cfg = _cfgFor(local);
        cfg.sweepDomain = 3;
        assertEq(this.externalCheckConfig(cfg, DEPLOYER, path), "");
        vm.removeFile(path);
    }

    /// @dev Domain 3 is refused and domain 0 accepted for `govChainId`.
    function _checkDomain(address router, uint256 govChainId) internal {
        string memory path = _govManifest(router, govChainId);
        PoolConfig memory cfg = _cfgFor(router);
        cfg.sweepDomain = 3;
        vm.expectRevert(abi.encodeWithSelector(SweepDomainMismatch.selector, 3, 0, govChainId));
        this.externalCheckConfig(cfg, DEPLOYER, path);
        cfg.sweepDomain = 0;
        assertEq(this.externalCheckConfig(cfg, DEPLOYER, path), "");
        vm.removeFile(path);
    }

    /// The test chains are a closed list. The anvil ids are `dev-deploy.sh`'s,
    /// the e2e fixture's and the two node anvil suites'.
    function test_isTestChain_isAClosedList() public pure {
        uint256[12] memory test = [
            uint256(31_337),
            31_337_690,
            31_337_691,
            31_337_690_000,
            11_155_111, // Ethereum Sepolia
            421_614, // Arbitrum Sepolia
            84_532, // Base Sepolia
            11_155_420, // OP Sepolia
            43_113, // Avalanche Fuji
            59_141, // Linea Sepolia
            80_002, // Polygon Amoy
            1301 // Unichain Sepolia
        ];
        for (uint256 i = 0; i < test.length; i++) {
            assertTrue(_isTestChain(test[i]), vm.toString(test[i]));
        }
        // Ethereum, OP, Unichain, Polygon, Base, Arbitrum, Avalanche, Linea and
        // an id no chain has.
        uint256[9] memory production = [uint256(1), 10, 130, 137, 8453, 42_161, 43_114, 59_144, 31_337_999];
        for (uint256 i = 0; i < production.length; i++) {
            assertFalse(_isTestChain(production[i]), vm.toString(production[i]));
        }
    }

    /// A chain the script does not know gets every production check, and takes
    /// the mainnet manifest.
    function test_checkConfig_anUnlistedChainIsAProductionChain() public {
        vm.chainId(130); // Unichain
        address router = address(0x6008);
        string memory path = _govManifest(router, ETHEREUM);
        PoolConfig memory cfg = _cfgFor(router);

        vm.expectRevert(GovManifestRequired.selector);
        this.externalCheckConfig(cfg, DEPLOYER, "");
        vm.expectRevert(abi.encodeWithSelector(PauserNotAContract.selector, TEST_PAUSER));
        this.externalCheckConfig(cfg, DEPLOYER, path);

        vm.etch(TEST_PAUSER, hex"00");
        assertEq(this.externalCheckConfig(cfg, DEPLOYER, path), "");
        vm.removeFile(path);
    }

    /// CCTP refuses a burn to its own chain, so a pool on Ethereum cannot sweep
    /// to the suite on Ethereum. The same holds on Sepolia, with a manifest or
    /// without one.
    function test_checkConfig_rejectsASweepToItsOwnDomain() public {
        vm.etch(TEST_PAUSER, hex"00");
        _mockLocalDomain(0);
        bytes memory refused = abi.encodeWithSelector(SweepToLocalDomain.selector, 0);

        vm.chainId(ETHEREUM);
        address router = address(0x6009);
        string memory path = _govManifest(router, ETHEREUM);
        PoolConfig memory cfg = _cfgFor(router);
        vm.expectRevert(refused);
        this.externalCheckConfig(cfg, DEPLOYER, path);
        vm.removeFile(path);

        vm.chainId(ETHEREUM_SEPOLIA);
        router = address(0x600a);
        path = _govManifest(router, ETHEREUM_SEPOLIA);
        cfg = _cfgFor(router);
        vm.expectRevert(refused);
        this.externalCheckConfig(cfg, DEPLOYER, path);
        vm.expectRevert(refused);
        this.externalCheckConfig(cfg, DEPLOYER, "");

        vm.chainId(ARBITRUM_SEPOLIA);
        _mockLocalDomain(3);
        assertEq(this.externalCheckConfig(cfg, DEPLOYER, path), "");
        vm.removeFile(path);
    }

    /// Only a local anvil chain takes a messenger that names no domain. The mock
    /// has no `localMessageTransmitter`, like `LoopbackCctp`.
    function test_checkConfig_onlyALocalChainTakesAMessengerWithoutADomain() public {
        vm.clearMockedCalls();
        PoolConfig memory cfg = _cfg();
        cfg.tokenMessenger = new MockTokenMessengerV2(0);
        this.externalCheckConfig(cfg, DEPLOYER, "");

        vm.chainId(ARBITRUM_SEPOLIA);
        vm.expectRevert(abi.encodeWithSelector(LocalDomainUnreadable.selector, address(cfg.tokenMessenger)));
        this.externalCheckConfig(cfg, DEPLOYER, "");

        // No code at the address, and a transmitter that does not answer.
        cfg.tokenMessenger = ITokenMessengerV2(address(0x6010));
        vm.expectRevert(abi.encodeWithSelector(LocalDomainUnreadable.selector, address(0x6010)));
        this.externalCheckConfig(cfg, DEPLOYER, "");
        vm.mockCall(address(0x6010), abi.encodeWithSignature("localMessageTransmitter()"), abi.encode(address(0x6011)));
        vm.expectRevert(abi.encodeWithSelector(LocalDomainUnreadable.selector, address(0x6010)));
        this.externalCheckConfig(cfg, DEPLOYER, "");
    }

    function test_checkConfig_productionChainNeedsManifest() public {
        PoolConfig memory cfg = _cfg();
        vm.chainId(ARBITRUM_ONE);
        vm.expectRevert(GovManifestRequired.selector);
        this.externalCheckConfig(cfg, DEPLOYER, "");
    }

    function test_checkConfig_productionChainRejectsDeployerPauser() public {
        string memory path = _govManifest(TEST_ROUTER, ETHEREUM);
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
