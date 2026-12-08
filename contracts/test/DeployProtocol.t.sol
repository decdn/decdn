// SPDX-License-Identifier: MIT
pragma solidity 0.8.28;

import { Test } from "forge-std/Test.sol";
import { ERC20 } from "@openzeppelin/contracts/token/ERC20/ERC20.sol";
import { IERC20 } from "@openzeppelin/contracts/token/ERC20/IERC20.sol";
import { Pausable } from "@openzeppelin/contracts/utils/Pausable.sol";
import { IAccessControl } from "@openzeppelin/contracts/access/IAccessControl.sol";
import { AccessControl } from "@openzeppelin/contracts/access/AccessControl.sol";
import { TimelockController } from "@openzeppelin/contracts/governance/TimelockController.sol";

import { BaseProtocolDeploy } from "../script/BaseProtocolDeploy.s.sol";
import { TransitionToGovernor } from "../script/TransitionToGovernor.s.sol";
import { IEd25519Verifier } from "../src/interfaces/IEd25519Verifier.sol";
import { IMessageTransmitterV2 } from "../src/interfaces/ICctpV2.sol";
import { FeeRouter } from "../src/FeeRouter.sol";
import { IFeeRouter } from "../src/interfaces/IFeeRouter.sol";
import { IOperatorRegistry } from "../src/interfaces/IOperatorRegistry.sol";
import { LoopbackCctp } from "../testnet/LoopbackCctp.sol";
import { Token } from "../src/Token.sol";
import { BetaToken } from "../src/BetaToken.sol";
import { DecdnGovernor } from "../src/DecdnGovernor.sol";
import { PublisherRegistry } from "../src/PublisherRegistry.sol";
import { GovernedAccessControl } from "../src/GovernedAccessControl.sol";

import { MockEd25519Verifier } from "./mocks/MockEd25519Verifier.sol";

/// @dev Stand-in for the ADR 009 5-of-9 bootstrap-governance multisig. It must hold
///      code: `_deployGovernor` rejects an EOA with `BootstrapMultisigNotAContract`,
///      because a typo'd or dead address seated as the Timelock's only proposer
///      leaves the protocol permanently ungovernable.
contract MockMultisig { }

/// @dev A governed target without the `GovernedAccessControl` renounce guard:
///      the Timelock holds `GOVERNANCE_ROLE` and no one holds `DEFAULT_ADMIN_ROLE`.
contract PlainGoverned is AccessControl {
    constructor(address timelock) {
        _grantRole(keccak256("GOVERNANCE_ROLE"), timelock);
    }
}

contract DeployUSDC is ERC20 {
    constructor() ERC20("USDC", "USDC") { }

    function decimals() public pure override returns (uint8) {
        return 6;
    }
}

/// @title DeployProtocolTest — companion in-process test for the production
///        deploy script (issue #694).
/// @notice Asserts the post-deploy role topology matches ADR 016 § Role Matrix
///         and that `_assertNoBackDoors` is a real guard, not a no-op.
///         The script itself runs the same `_runFullDeploy` pipeline under
///         `vm.startBroadcast`; this test runs it under the test contract's
///         own context so it asserts state without relying on a fork.
contract DeployProtocolTest is Test, BaseProtocolDeploy {
    address internal emergencyMultisig = address(0xC0DE);
    /// @dev Holder of FOUNDATION_ROLE, distinct from the deployer.
    address internal foundation = address(0xF0F0);
    address internal initialTokenHolder = address(0xBEEF);
    /// @dev Genesis ManualVettingPolicy VETTER_ROLE holder (ADR 011).
    address internal initialVetter = address(0xDECAF);
    /// @dev ADR 009's 5-of-9 bootstrap-governance multisig, distinct from the 3-of-5
    ///      emergency multisig above. Only used by the bootstrap-mode tests.
    address internal bootstrapMultisig = address(new MockMultisig());
    /// @dev The multisig `TransitionToGovernor` seats with `CANCELLER_ROLE`.
    address internal cancellerMultisig = address(new MockMultisig());

    /// @dev k = 1e-9: with the 1B genesis supply, 1 TOKEN per Mbps per epoch.
    uint256 internal constant LAUNCH_K = 1e9;

    Deployment internal d;
    DeployConfig internal cfg;

    function setUp() public {
        // A live chain is never in epoch 0; deploy where one would.
        vm.warp(30 days);
        cfg = _testConfig();
        d = _runFullDeploy(cfg);
    }

    function _testConfig() internal returns (DeployConfig memory) {
        DeployUSDC usdc = new DeployUSDC();
        MockEd25519Verifier ed = new MockEd25519Verifier();
        LoopbackCctp cctp = new LoopbackCctp(0);
        return DeployConfig({
            usdc: usdc,
            ed25519Verifier: ed,
            deployer: address(this),
            emergencyMultisig: emergencyMultisig,
            foundation: foundation,
            initialTokenHolder: initialTokenHolder,
            betaToken: false,
            feeRecipient: address(0xFEE),
            initialVetter: initialVetter,
            timelockDelay: 48 hours,
            // Direct-to-Timelock handoff; the ADR 009 bootstrap phase is opt-in.
            bootstrapMultisig: address(0),
            launchK: LAUNCH_K,
            currentTermsHash: keccak256("decdn operator terms v1"),
            cctpMessageTransmitter: IMessageTransmitterV2(address(cctp)),
            cctpTokenMessenger: address(cctp)
        });
    }

    // Role-matrix assertions (ADR 016 § Access Control Matrix). The governance
    // lifecycle suite deploys through the same `BaseProtocolDeploy`, so these
    // pin the role hand-off it relies on too.

    function test_roleMatrix_timelockHoldsGovernanceOnEveryTarget() public view {
        address tl = address(d.timelock);
        assertTrue(d.router.hasRole(GOVERNANCE_ROLE, tl), "router gov");
        assertTrue(d.operatorRegistry.hasRole(GOVERNANCE_ROLE, tl), "operatorRegistry gov");
        assertTrue(d.blacklist.hasRole(GOVERNANCE_ROLE, tl), "blacklist gov");
        assertTrue(d.registry.hasRole(GOVERNANCE_ROLE, tl), "registry gov");
    }

    // #2028 — DEFAULT_ADMIN_ROLE is renounced to no one at deploy end, so the role
    // table is frozen and no master key survives. The Timelock governs via
    // GOVERNANCE_ROLE (asserted above); it must NOT hold DEFAULT_ADMIN_ROLE, or a
    // captured governance could grantRole(GOVERNANCE_ROLE, anyEOA) and bypass the
    // whole vote+timelock envelope.
    function test_roleMatrix_defaultAdminRenouncedOnEveryTarget() public view {
        address tl = address(d.timelock);
        assertFalse(d.router.hasRole(DEFAULT_ADMIN_ROLE, tl), "router admin master key");
        assertFalse(d.operatorRegistry.hasRole(DEFAULT_ADMIN_ROLE, tl), "operatorRegistry admin master key");
        assertFalse(d.blacklist.hasRole(DEFAULT_ADMIN_ROLE, tl), "blacklist admin master key");
        assertFalse(d.registry.hasRole(DEFAULT_ADMIN_ROLE, tl), "registry admin master key");
        assertFalse(d.originAssignment.hasRole(DEFAULT_ADMIN_ROLE, tl), "originAssignment admin master key");
        assertFalse(d.vettingPolicy.hasRole(DEFAULT_ADMIN_ROLE, tl), "vettingPolicy admin master key");
    }

    // #2028 — the rotatable off-chain-key roles are FOUNDATION_ROLE-administered,
    // so a compromised key is rotated out by the foundation after
    // DEFAULT_ADMIN_ROLE is renounced. GOVERNANCE_ROLE itself stays under the
    // unheld DEFAULT_ADMIN_ROLE: frozen, so no new governance key can be minted.
    function test_roleMatrix_rotatableRolesAdminedByFoundation() public view {
        assertEq(
            d.operatorRegistry.getRoleAdmin(d.operatorRegistry.PAUSER_ROLE()),
            FOUNDATION_ROLE,
            "operatorRegistry pauser admin"
        );
        assertEq(d.router.getRoleAdmin(d.router.PAUSER_ROLE()), FOUNDATION_ROLE, "router pauser admin");
        assertEq(
            d.originAssignment.getRoleAdmin(d.originAssignment.EMERGENCY_ROLE()),
            FOUNDATION_ROLE,
            "originAssignment emergency admin"
        );
        // GOVERNANCE_ROLE is frozen: its admin is the renounced DEFAULT_ADMIN_ROLE.
        assertEq(d.router.getRoleAdmin(GOVERNANCE_ROLE), DEFAULT_ADMIN_ROLE, "governance role frozen");
    }

    // #2028 acceptance — no new GOVERNANCE_ROLE holder can be minted post-handoff.
    // Its admin is the renounced DEFAULT_ADMIN_ROLE, so even the Timelock's own
    // grantRole reverts. A captor cannot hand itself a standing key that bypasses
    // the vote+delay envelope.
    function test_2028_governanceRoleCannotBeGrantedAfterHandoff() public {
        address attacker = address(0xA11CE);
        vm.prank(address(d.timelock));
        vm.expectRevert(
            abi.encodeWithSelector(
                IAccessControl.AccessControlUnauthorizedAccount.selector, address(d.timelock), DEFAULT_ADMIN_ROLE
            )
        );
        d.router.grantRole(GOVERNANCE_ROLE, attacker);
    }

    // #2028 acceptance — a compromised emergency pauser stays rotatable. The
    // foundation holds FOUNDATION_ROLE, which admins PAUSER_ROLE, so it can
    // seat a new pauser and evict the old one without the Timelock delay.
    function test_2028_pauserRotatableByFoundation() public {
        address newPauser = address(0xBEEF);
        bytes32 pauser = d.router.PAUSER_ROLE();
        vm.startPrank(foundation);
        d.router.grantRole(pauser, newPauser);
        d.router.revokeRole(pauser, emergencyMultisig);
        vm.stopPrank();
        assertTrue(d.router.hasRole(pauser, newPauser), "new pauser seated");
        assertFalse(d.router.hasRole(pauser, emergencyMultisig), "old pauser evicted");
    }

    function test_roleMatrix_deployerHoldsNoRoleAnywhere() public view {
        address dep = cfg.deployer;
        assertFalse(d.router.hasRole(GOVERNANCE_ROLE, dep), "router gov back door");
        assertFalse(d.operatorRegistry.hasRole(GOVERNANCE_ROLE, dep), "operatorRegistry gov back door");
        assertFalse(d.blacklist.hasRole(GOVERNANCE_ROLE, dep), "blacklist gov back door");
        assertFalse(d.registry.hasRole(GOVERNANCE_ROLE, dep), "registry gov back door");

        assertFalse(d.router.hasRole(DEFAULT_ADMIN_ROLE, dep), "router admin back door");
        assertFalse(d.operatorRegistry.hasRole(DEFAULT_ADMIN_ROLE, dep), "operatorRegistry admin back door");
        assertFalse(d.blacklist.hasRole(DEFAULT_ADMIN_ROLE, dep), "blacklist admin back door");
        assertFalse(d.registry.hasRole(DEFAULT_ADMIN_ROLE, dep), "registry admin back door");

        assertFalse(d.timelock.hasRole(DEFAULT_ADMIN_ROLE, dep), "timelock admin back door");
    }

    function test_roleMatrix_emergencyMultisigGrants() public view {
        assertTrue(
            d.originAssignment.hasRole(d.originAssignment.EMERGENCY_ROLE(), emergencyMultisig),
            "originAssignment emergency"
        );
    }

    // The emergency multisig must hold PAUSER_ROLE on every deployed Pausable
    // target at the end of deploy (ADR 016 § Role Inventory). No constructor
    // grants it, so a missing wiring step would leave the protocol with no live
    // pauser until a 48h-delayed governance proposal.
    function test_roleMatrix_pauserIsEmergencyMultisig() public view {
        assertTrue(
            d.operatorRegistry.hasRole(d.operatorRegistry.PAUSER_ROLE(), emergencyMultisig), "operatorRegistry pauser"
        );
        assertTrue(d.router.hasRole(d.router.PAUSER_ROLE(), emergencyMultisig), "router pauser");
    }

    // Holding PAUSER_ROLE is necessary but not sufficient: the deployed multisig
    // must ACTUALLY pause, and a whenNotPaused entrypoint must then revert.
    // A `declareMbps` raise is a clean paused-blocked entrypoint (no token
    // prerequisites).
    function test_emergencyMultisig_canPauseAndBlockEntrypoint() public {
        vm.prank(emergencyMultisig);
        d.operatorRegistry.pause();
        assertTrue(d.operatorRegistry.paused(), "operatorRegistry paused by multisig");

        vm.expectRevert(Pausable.EnforcedPause.selector);
        d.operatorRegistry.declareMbps(100);

        vm.prank(emergencyMultisig);
        d.operatorRegistry.unpause();
        assertFalse(d.operatorRegistry.paused(), "operatorRegistry unpaused by multisig");
    }

    // -----------------------------------------------------------------
    // Cross-contract wiring (ADR 016 § Post-Deployment Initialization)
    // -----------------------------------------------------------------

    function test_crossContractWiring_peerBindings() public view {
        assertEq(address(d.sweepReceiver.feeRouter()), address(d.router), "sweepReceiver deposits into router");
        assertEq(address(d.sweepReceiver.usdc()), address(cfg.usdc), "sweepReceiver usdc binding");
        assertEq(address(d.operatorRegistry.token()), address(d.token), "operatorRegistry token binding");
        assertEq(address(d.governor.operatorRegistry()), address(d.operatorRegistry), "governor operatorRegistry");
        assertEq(address(d.originAssignment.operatorRegistry()), address(d.operatorRegistry), "origin registry");
        assertEq(
            address(d.sweepReceiver.messageTransmitter()),
            address(cfg.cctpMessageTransmitter),
            "sweepReceiver messageTransmitter binding"
        );
        assertEq(d.sweepReceiver.tokenMessenger(), cfg.cctpTokenMessenger, "sweepReceiver tokenMessenger binding");
        assertEq(
            address(d.originAssignment.vettingPolicy()),
            address(d.vettingPolicy),
            "originAssignment vetting-policy binding"
        );
    }

    /// The genesis vetter is seated with VETTER_ROLE; the deployer is not. The
    /// role's admin is FOUNDATION_ROLE, held by the foundation, so the
    /// foundation, not the deployer, controls the vetter set after the handoff.
    function test_manualVettingPolicy_vetterSeatedAndAdministeredByFoundation() public view {
        bytes32 vetterRole = d.vettingPolicy.VETTER_ROLE();
        assertTrue(d.vettingPolicy.hasRole(vetterRole, initialVetter), "genesis vetter holds VETTER_ROLE");
        assertFalse(d.vettingPolicy.hasRole(vetterRole, address(this)), "deployer is not a vetter");
        assertEq(d.vettingPolicy.getRoleAdmin(vetterRole), FOUNDATION_ROLE, "FOUNDATION_ROLE admins the vetter set");
        assertTrue(d.vettingPolicy.hasRole(GOVERNANCE_ROLE, address(d.timelock)), "Timelock governs the vetting policy");
    }

    // FOUNDATION_ROLE: the foundation holds it on every target with a
    // foundation-gated call, the deployer holds it nowhere, and GOVERNANCE_ROLE
    // administers it.
    function test_roleMatrix_foundationHoldsRoleDeployerDoesNot() public view {
        IAccessControl[5] memory targets = [
            IAccessControl(address(d.router)),
            IAccessControl(address(d.operatorRegistry)),
            IAccessControl(address(d.blacklist)),
            IAccessControl(address(d.originAssignment)),
            IAccessControl(address(d.vettingPolicy))
        ];
        for (uint256 i = 0; i < targets.length; i++) {
            assertTrue(targets[i].hasRole(FOUNDATION_ROLE, foundation), "foundation holds FOUNDATION_ROLE");
            assertFalse(targets[i].hasRole(FOUNDATION_ROLE, cfg.deployer), "deployer holds no FOUNDATION_ROLE");
            assertEq(targets[i].getRoleAdmin(FOUNDATION_ROLE), GOVERNANCE_ROLE, "GOVERNANCE_ROLE admins foundation");
        }
        assertFalse(d.registry.hasRole(FOUNDATION_ROLE, foundation), "registry has no foundation call");
        assertFalse(d.timelock.hasRole(FOUNDATION_ROLE, address(d.timelock)), "Timelock holds no foundation power");
    }

    function test_roleMatrix_peerRoleAdminsAreFoundation() public view {
        assertEq(d.operatorRegistry.getRoleAdmin(d.operatorRegistry.PAUSER_ROLE()), FOUNDATION_ROLE);
        assertEq(d.router.getRoleAdmin(d.router.PAUSER_ROLE()), FOUNDATION_ROLE);
        assertEq(d.originAssignment.getRoleAdmin(d.originAssignment.EMERGENCY_ROLE()), FOUNDATION_ROLE);
        assertEq(d.vettingPolicy.getRoleAdmin(d.vettingPolicy.VETTER_ROLE()), FOUNDATION_ROLE);
    }

    /// The foundation, not the Timelock, rotates a compromised pauser.
    function test_foundation_rotatesPauserTimelockCannot() public {
        bytes32 pauser = d.router.PAUSER_ROLE();
        vm.prank(address(d.timelock));
        vm.expectRevert(
            abi.encodeWithSelector(
                IAccessControl.AccessControlUnauthorizedAccount.selector, address(d.timelock), FOUNDATION_ROLE
            )
        );
        d.router.grantRole(pauser, address(0xBEEF));

        vm.startPrank(foundation);
        d.router.grantRole(pauser, address(0xBEEF));
        d.router.revokeRole(pauser, emergencyMultisig);
        vm.stopPrank();
        assertTrue(d.router.hasRole(pauser, address(0xBEEF)));
        assertFalse(d.router.hasRole(pauser, emergencyMultisig));
    }

    // -----------------------------------------------------------------
    // Governor / Timelock binding
    // -----------------------------------------------------------------

    function test_governor_timelockBinding() public view {
        assertEq(d.governor.timelock(), address(d.timelock), "governor.timelock");
        assertTrue(d.timelock.hasRole(d.timelock.PROPOSER_ROLE(), address(d.governor)), "proposer");
        assertTrue(d.timelock.hasRole(d.timelock.CANCELLER_ROLE(), address(d.governor)), "canceller");
        assertEq(d.timelock.getMinDelay(), cfg.timelockDelay, "min delay");
    }

    function test_governor_openExecutor() public view {
        // Open executor: address(0) holds EXECUTOR_ROLE so anyone may execute
        // after the delay. Standard OZ pattern: the privileged step is the
        // 48h schedule (ADR 009), not the execute call.
        assertTrue(d.timelock.hasRole(d.timelock.EXECUTOR_ROLE(), address(0)), "open executor");
    }

    // -----------------------------------------------------------------
    // OperatorRegistry + FeeRouter launch state
    // -----------------------------------------------------------------

    function test_operatorRegistry_launchState() public view {
        assertEq(d.operatorRegistry.k(), LAUNCH_K, "launch k");
        // k = 1e-9 against the 1B genesis supply: 1 TOKEN per Mbps per epoch.
        assertEq(d.operatorRegistry.currentRate(), 1e18, "1 TOKEN per Mbps per epoch");
        assertEq(d.operatorRegistry.currentTermsHash(), cfg.currentTermsHash, "terms hash");
        assertEq(d.operatorRegistry.maxMultiaddrSize(), 1024, "max multiaddr size");
        assertEq(d.originAssignment.MAX_ORIGINS_PER_NAMESPACE(), 10, "origin cap");
    }

    /// @notice The deploy wires the recipient the config names.
    function test_feeRouter_paysNamedRecipient() public view {
        assertEq(d.router.feeRecipient(), address(0xFEE), "named recipient wired");
    }

    /// @notice After the handoff the Timelock cannot name itself the fee
    ///         recipient, even through a sensitive proposal.
    function test_feeRouter_timelockCannotNameItself() public {
        vm.prank(address(d.timelock));
        vm.expectRevert(abi.encodeWithSelector(FeeRouter.RecipientIsGovernance.selector, address(d.timelock)));
        d.router.setFeeRecipient(address(d.timelock));
    }

    /// @notice The deploy requires a fee recipient on every chain.
    function test_revertsWithoutFeeRecipient() public {
        DeployConfig memory bad = _testConfig();
        bad.feeRecipient = address(0);
        vm.expectRevert(BaseProtocolDeploy.FeeRecipientRequired.selector);
        this.externalRunFullDeploy(bad);
    }

    /// @notice The deploy refuses the Timelock as the fee recipient: an
    ///         ordinary proposal could move the fees it holds.
    function test_revertsWhenFeeRecipientIsTimelock() public {
        DeployConfig memory bad = _testConfig();
        // The Timelock is the deploy's first CREATE.
        address timelock = vm.computeCreateAddress(address(this), vm.getNonce(address(this)));
        bad.feeRecipient = timelock;
        vm.expectRevert(abi.encodeWithSelector(BaseProtocolDeploy.FeeRecipientIsTimelock.selector, timelock));
        this.externalRunFullDeploy(bad);
    }

    function test_token_initialHolderHoldsFullSupply() public view {
        Token token = Token(address(d.token));
        assertEq(token.balanceOf(initialTokenHolder), token.TOTAL_SUPPLY(), "initial holder");
        assertEq(token.totalSupply(), 1_000_000_000e18, "total supply");
    }

    // -----------------------------------------------------------------
    // BetaToken deploy
    // -----------------------------------------------------------------

    function _betaConfig() internal returns (DeployConfig memory c) {
        c = _testConfig();
        c.betaToken = true;
        c.initialTokenHolder = c.deployer;
    }

    /// @notice A beta deploy seats `BetaToken`, names the deployed registry on
    ///         it, and binds the registry to it, all in the one deploy.
    function test_betaToken_deployNamesRegistry() public {
        Deployment memory bd = _runFullDeploy(_betaConfig());
        BetaToken beta = BetaToken(address(bd.token));
        assertEq(beta.distributor(), address(this), "deployer distributes");
        assertEq(beta.registry(), address(bd.operatorRegistry), "registry named on the token");
        assertEq(beta.balanceOf(address(this)), beta.TOTAL_SUPPLY(), "distributor holds the supply");
        assertEq(address(bd.operatorRegistry.token()), address(beta), "registry deposits beta TOKEN");
        // `registry` is write-once, so the deployer cannot re-point it later.
        vm.expectRevert(BetaToken.RegistryAlreadySet.selector);
        beta.setRegistry(address(0xBAD));
    }

    /// @notice A distributor other than the deployer could not name the
    ///         registry on the token, so the deploy refuses up front.
    function test_betaToken_revertsWhenDistributorIsNotDeployer() public {
        DeployConfig memory bad = _betaConfig();
        bad.initialTokenHolder = address(0xBEEF);
        vm.expectRevert(abi.encodeWithSelector(BaseProtocolDeploy.BetaDistributorNotDeployer.selector, address(0xBEEF)));
        this.externalRunFullDeploy(bad);
    }

    // -----------------------------------------------------------------
    // `_assertNoBackDoors` is a real guard
    // -----------------------------------------------------------------

    // `_assertNoBackDoors` must REVERT if the handoff is incomplete. Without this
    // guarantee, the script silently succeeds even when the deployer keeps
    // god-mode on a target, the failure mode #694 closes.
    function test_assertNoBackDoors_revertsWhenHandoffIncomplete() public {
        DeployConfig memory cfg2 = _testConfig();
        // Run deploy + governance + wiring, but DELIBERATELY skip the handoff.
        Deployment memory d2 = _deployTargets(cfg2, _deployTimelock(cfg2));
        _deployGovernor(cfg2, d2);
        _wireCrossContractRoles(cfg2, d2);
        // Sanity: deployer still holds GOVERNANCE_ROLE on router (handoff skipped).
        assertTrue(d2.router.hasRole(GOVERNANCE_ROLE, cfg2.deployer), "precondition gov");
        assertTrue(d2.router.hasRole(DEFAULT_ADMIN_ROLE, cfg2.deployer), "precondition admin");

        // `vm.expectRevert` only catches reverts at external-call boundaries,
        // so route through `this.<external wrapper>` instead of calling the
        // internal `_assertNoBackDoors` directly.
        vm.expectRevert(
            abi.encodeWithSelector(
                BaseProtocolDeploy.DeployerStillHoldsRole.selector, address(d2.router), GOVERNANCE_ROLE
            )
        );
        this.externalAssertNoBackDoors(cfg2, d2);
    }

    function externalAssertNoBackDoors(DeployConfig calldata cfg2, Deployment calldata d2) external view {
        _assertNoBackDoors(cfg2, d2);
    }

    // The payment path: `CctpSweepReceiver → FeeRouter → fee recipient`, the
    // registry's TOKEN, and the Governor's vote-weight source. Each binding is immutable but the recipient, so a mis-wire cannot be
    // fixed after the deploy; `_assertNoBackDoors` re-reads every one. Each
    // test below breaks exactly one pointer (with `vm.mockCall`, the only way
    // to move an immutable) and expects that pointer's `BindingNotWired`.

    function _expectBindingNotWired(address target, address expected, address actual) internal {
        vm.expectRevert(abi.encodeWithSelector(BaseProtocolDeploy.BindingNotWired.selector, target, expected, actual));
        this.externalAssertNoBackDoors(cfg, d);
    }

    function test_assertNoBackDoors_sanityPassesOnTheDeploy() public view {
        this.externalAssertNoBackDoors(cfg, d);
    }

    function test_assertNoBackDoors_revertsWhenReceiverPaysAnotherRouter() public {
        vm.mockCall(
            address(d.sweepReceiver),
            abi.encodeWithSelector(d.sweepReceiver.feeRouter.selector),
            abi.encode(address(0xBAD))
        );
        _expectBindingNotWired(address(d.sweepReceiver), address(d.router), address(0xBAD));
    }

    function test_assertNoBackDoors_revertsWhenRouterPaysAnotherRecipient() public {
        vm.prank(address(d.timelock));
        d.router.setFeeRecipient(address(0xBAD));
        _expectBindingNotWired(address(d.router), address(0xFEE), address(0xBAD));
    }

    /// @notice The expected recipient is the one the config names, so a deploy
    ///         that wired another fails.
    function test_assertNoBackDoors_revertsWhenNamedRecipientNotWired() public {
        DeployConfig memory named = cfg;
        named.feeRecipient = address(0xF00);
        vm.expectRevert(
            abi.encodeWithSelector(
                BaseProtocolDeploy.BindingNotWired.selector, address(d.router), address(0xF00), address(0xFEE)
            )
        );
        this.externalAssertNoBackDoors(named, d);
    }

    function test_assertNoBackDoors_revertsWhenGovernorReadsAnotherRegistry() public {
        vm.mockCall(
            address(d.governor),
            abi.encodeWithSelector(d.governor.operatorRegistry.selector),
            abi.encode(address(0xBAD))
        );
        _expectBindingNotWired(address(d.governor), address(d.operatorRegistry), address(0xBAD));
    }

    /// @notice A real, independently deployed Governor bound to another
    ///         registry: the same check without a mock.
    function test_assertNoBackDoors_revertsOnForeignGovernor() public {
        Deployment memory other = _runFullDeploy(_testConfig());
        DecdnGovernor foreign = new DecdnGovernor(IOperatorRegistry(address(other.operatorRegistry)), d.timelock);
        Deployment memory d2 = d;
        d2.governor = foreign;
        vm.expectRevert(
            abi.encodeWithSelector(
                BaseProtocolDeploy.BindingNotWired.selector,
                address(foreign),
                address(d.operatorRegistry),
                address(other.operatorRegistry)
            )
        );
        this.externalAssertNoBackDoors(cfg, d2);
    }

    function test_assertNoBackDoors_revertsWhenRegistryHoldsAnotherToken() public {
        vm.mockCall(
            address(d.operatorRegistry),
            abi.encodeWithSelector(d.operatorRegistry.token.selector),
            abi.encode(address(0xBAD))
        );
        _expectBindingNotWired(address(d.operatorRegistry), address(d.token), address(0xBAD));
    }

    /// @notice A beta deploy also checks the token's registry pointer, which
    ///         gates every listed operator's deposit and withdrawal.
    function test_assertNoBackDoors_revertsWhenBetaTokenNamesAnotherRegistry() public {
        DeployConfig memory bc = _betaConfig();
        Deployment memory bd = _runFullDeploy(bc);
        vm.mockCall(
            address(bd.token),
            abi.encodeWithSelector(BetaToken(address(bd.token)).registry.selector),
            abi.encode(address(0xBAD))
        );
        vm.expectRevert(
            abi.encodeWithSelector(
                BaseProtocolDeploy.BindingNotWired.selector,
                address(bd.token),
                address(bd.operatorRegistry),
                address(0xBAD)
            )
        );
        this.externalAssertNoBackDoors(bc, bd);
    }

    // `_assertPeerRolesWired` must REVERT when a peer role grant did not land.
    // Every other peer role is granted; only the emergency multisig's
    // EMERGENCY_ROLE on OriginAssignment is skipped, which is the exact gap the
    // guard exists to catch.
    function test_assertPeerRolesWired_revertsWhenNamespaceSuspensionUnwired() public {
        DeployConfig memory cfg2 = _testConfig();
        Deployment memory d2 = _deployTargets(cfg2, _deployTimelock(cfg2));
        _deployGovernor(cfg2, d2);
        // Deployer still holds the admin roles (handoff skipped).
        bytes32 registryPauser = d2.operatorRegistry.PAUSER_ROLE();
        bytes32 routerPauser = d2.router.PAUSER_ROLE();
        bytes32 emergencyRole = d2.originAssignment.EMERGENCY_ROLE();
        vm.startPrank(cfg2.deployer);
        IAccessControl[5] memory foundationTargets = _foundationTargets(d2);
        for (uint256 i = 0; i < foundationTargets.length; i++) {
            foundationTargets[i].grantRole(FOUNDATION_ROLE, cfg2.foundation);
            foundationTargets[i].grantRole(FOUNDATION_ROLE, cfg2.deployer);
        }
        d2.operatorRegistry.grantRole(registryPauser, cfg2.emergencyMultisig);
        d2.router.grantRole(routerPauser, cfg2.emergencyMultisig);
        vm.stopPrank();
        vm.expectRevert(
            abi.encodeWithSelector(
                BaseProtocolDeploy.PeerRoleNotWired.selector,
                address(d2.originAssignment),
                emergencyRole,
                cfg2.emergencyMultisig
            )
        );
        this.externalAssertPeerRolesWired(cfg2, d2);
    }

    function externalAssertPeerRolesWired(DeployConfig calldata cfg2, Deployment calldata d2) external view {
        _assertPeerRolesWired(cfg2, d2);
    }

    // The OTHER half of the symmetric guard: a handoff that revoked the deployer
    // but failed to grant the Timelock leaves a contract ungoverned. The handoff
    // is skipped and the deployer revokes its own GOVERNANCE_ROLE on the router,
    // so the back-door checks pass and `GovernanceNotHandedOff` must fire.
    function test_assertNoBackDoors_revertsWhenTimelockMissingRole() public {
        DeployConfig memory cfg2 = _testConfig();
        Deployment memory d2 = _deployTargets(cfg2, _deployTimelock(cfg2));
        _deployGovernor(cfg2, d2);
        _wireCrossContractRoles(cfg2, d2);
        d2.router.revokeRole(FOUNDATION_ROLE, cfg2.deployer);
        d2.router.revokeRole(GOVERNANCE_ROLE, cfg2.deployer);

        vm.expectRevert(
            abi.encodeWithSelector(
                BaseProtocolDeploy.GovernanceNotHandedOff.selector, address(d2.router), GOVERNANCE_ROLE
            )
        );
        this.externalAssertNoBackDoors(cfg2, d2);
    }

    // #3054 — after the handoff the Timelock cannot renounce GOVERNANCE_ROLE on
    // any governed target, so no proposal can leave a contract ungoverned.
    function test_governanceRoleNotRenounceableOnAnyTarget() public {
        IAccessControl[6] memory targets = _governedTargets(d);
        address tl = address(d.timelock);
        for (uint256 i = 0; i < targets.length; i++) {
            vm.prank(tl);
            vm.expectRevert(GovernedAccessControl.GovernanceRoleNotRenounceable.selector);
            targets[i].renounceRole(GOVERNANCE_ROLE, tl);
            assertTrue(targets[i].hasRole(GOVERNANCE_ROLE, tl), "timelock keeps governance");
        }
    }

    // `_assertNoBackDoors` must REVERT when a target lets GOVERNANCE_ROLE be
    // renounced. A plain AccessControl stands in for the registry; every other
    // handoff property holds on it.
    function test_assertNoBackDoors_revertsWhenGovernanceRenounceable() public {
        Deployment memory d2 = d;
        PlainGoverned plain = new PlainGoverned(address(d.timelock));
        d2.registry = PublisherRegistry(address(plain));

        vm.expectRevert(abi.encodeWithSelector(BaseProtocolDeploy.GovernanceRoleRenounceable.selector, address(plain)));
        this.externalAssertNoBackDoors(cfg, d2);
    }

    // -----------------------------------------------------------------
    // ADR 009 § Bootstrap-multisig phase (issue #1175)
    //
    // Every test above covers the DEFAULT path, where `bootstrapMultisig` is zero
    // and `DecdnGovernor` is the Timelock's proposer from block one. The bootstrap
    // phase changes exactly one thing, who may SCHEDULE through the Timelock,
    // because the Timelock holds GOVERNANCE_ROLE on the targets in both modes, so
    // the 48h delay applies to the multisig's changes too. The target role matrix
    // is identical across modes, so these tests, not the matrix above, stand
    // between a bootstrap deploy and a Governor that can already propose against
    // a thin operator set.
    // -----------------------------------------------------------------

    function _bootstrapConfig() internal returns (DeployConfig memory bootCfg) {
        bootCfg = _testConfig();
        bootCfg.bootstrapMultisig = bootstrapMultisig;
    }

    function test_bootstrap_multisigProposesAndGovernorCannot() public {
        Deployment memory bd = _runFullDeploy(_bootstrapConfig());
        bytes32 proposerRole = bd.timelock.PROPOSER_ROLE();
        bytes32 cancellerRole = bd.timelock.CANCELLER_ROLE();

        assertTrue(bd.timelock.hasRole(proposerRole, bootstrapMultisig), "multisig proposes");
        assertTrue(bd.timelock.hasRole(cancellerRole, bootstrapMultisig), "multisig cancels");
        assertFalse(bd.timelock.hasRole(proposerRole, address(bd.governor)), "governor cannot propose yet");
        assertFalse(bd.timelock.hasRole(cancellerRole, address(bd.governor)), "governor cannot cancel yet");
    }

    /// @notice The role matrix on the targets is IDENTICAL to the default deploy,
    ///         which keeps the 48-hour delay on every bootstrap-phase parameter
    ///         change (ADR 009 § Capabilities). A design that gave the multisig
    ///         GOVERNANCE_ROLE directly would pass every other assertion in this
    ///         file while letting it act instantly.
    function test_bootstrap_timelockStillHoldsGovernanceOnTargets() public {
        Deployment memory bd = _runFullDeploy(_bootstrapConfig());
        address tl = address(bd.timelock);
        assertTrue(bd.router.hasRole(GOVERNANCE_ROLE, tl), "router gov");
        assertTrue(bd.operatorRegistry.hasRole(GOVERNANCE_ROLE, tl), "operatorRegistry gov");
        assertTrue(bd.blacklist.hasRole(GOVERNANCE_ROLE, tl), "blacklist gov");
        // DEFAULT_ADMIN_ROLE is renounced in both modes (#2028): no master key.
        assertFalse(bd.blacklist.hasRole(DEFAULT_ADMIN_ROLE, tl), "blacklist admin master key");
        // And the multisig holds nothing directly, so it cannot bypass the delay.
        assertFalse(bd.router.hasRole(GOVERNANCE_ROLE, bootstrapMultisig), "multisig has no direct gov");
        assertFalse(bd.operatorRegistry.hasRole(DEFAULT_ADMIN_ROLE, bootstrapMultisig), "multisig has no direct admin");
    }

    function test_bootstrap_deployerHoldsNoRoleAnywhere() public {
        DeployConfig memory bootCfg = _bootstrapConfig();
        Deployment memory bd = _runFullDeploy(bootCfg);
        address dep = bootCfg.deployer;
        assertFalse(bd.router.hasRole(GOVERNANCE_ROLE, dep), "router gov back door");
        assertFalse(bd.router.hasRole(DEFAULT_ADMIN_ROLE, dep), "router admin back door");
        assertFalse(bd.operatorRegistry.hasRole(GOVERNANCE_ROLE, dep), "operatorRegistry gov back door");
        assertFalse(bd.timelock.hasRole(DEFAULT_ADMIN_ROLE, dep), "timelock admin back door");
        assertFalse(bd.timelock.hasRole(bd.timelock.PROPOSER_ROLE(), dep), "deployer cannot propose");
    }

    /// @notice The delay is the point: a bootstrap-phase parameter change must be
    ///         scheduled and waited out, not executed on the spot.
    function test_bootstrap_multisigChangesAreTimelocked() public {
        Deployment memory bd = _runFullDeploy(_bootstrapConfig());
        address target = address(bd.operatorRegistry);
        bytes memory payload = abi.encodeCall(bd.operatorRegistry.setMinDeclaredMbps, (250));

        // Hoisted: a nested read inside the argument list would consume the
        // `vm.prank` before the pranked call ever runs.
        uint256 delay = bd.timelock.getMinDelay();
        vm.prank(bootstrapMultisig);
        bd.timelock.schedule(target, 0, payload, bytes32(0), bytes32(0), delay);

        // Not yet: the whole safeguard is that the operator set can see it coming.
        vm.expectPartialRevert(TimelockController.TimelockUnexpectedOperationState.selector);
        bd.timelock.execute(target, 0, payload, bytes32(0), bytes32(0));

        vm.warp(block.timestamp + delay + 1);
        bd.timelock.execute(target, 0, payload, bytes32(0), bytes32(0));
        assertEq(bd.operatorRegistry.minDeclaredMbps(), 250, "change landed after the delay");
    }

    // -----------------------------------------------------------------
    // TransitionToGovernor
    // -----------------------------------------------------------------

    /// @notice The five legs, in order, all targeting the Timelock with zero
    ///         value: grant the Governor PROPOSER + CANCELLER, revoke both from
    ///         the bootstrap multisig, grant CANCELLER to the canceller.
    function test_transitionBatch_fiveLegsInOrder() public {
        Deployment memory bd = _runFullDeploy(_bootstrapConfig());
        bytes32 proposerRole = bd.timelock.PROPOSER_ROLE();
        bytes32 cancellerRole = bd.timelock.CANCELLER_ROLE();
        (address[] memory t, uint256[] memory v, bytes[] memory p) = _transitionBatch(bd);

        assertEq(t.length, 5, "five targets");
        assertEq(v.length, 5, "five values");
        assertEq(p.length, 5, "five payloads");
        for (uint256 i = 0; i < 5; i++) {
            assertEq(t[i], address(bd.timelock), "every leg targets the Timelock");
            assertEq(v[i], 0, "no value");
        }
        assertEq(p[0], abi.encodeCall(IAccessControl.grantRole, (proposerRole, address(bd.governor))), "leg 1");
        assertEq(p[1], abi.encodeCall(IAccessControl.grantRole, (cancellerRole, address(bd.governor))), "leg 2");
        assertEq(p[2], abi.encodeCall(IAccessControl.revokeRole, (proposerRole, bootstrapMultisig)), "leg 3");
        assertEq(p[3], abi.encodeCall(IAccessControl.revokeRole, (cancellerRole, bootstrapMultisig)), "leg 4");
        assertEq(p[4], abi.encodeCall(IAccessControl.grantRole, (cancellerRole, cancellerMultisig)), "leg 5");
    }

    /// @notice The end-to-end ADR 009 lifecycle: the multisig schedules the batch
    ///         `script/TransitionToGovernor.s.sol` prints, and once it executes the
    ///         Governor proposes, the canceller can cancel, and the multisig can
    ///         never schedule again.
    function test_bootstrap_transitionBatchSwapsTheProposer() public {
        Deployment memory bd = _runFullDeploy(_bootstrapConfig());
        bytes32 proposerRole = bd.timelock.PROPOSER_ROLE();
        bytes32 cancellerRole = bd.timelock.CANCELLER_ROLE();

        _scheduleAndExecuteTransition(bd, cancellerMultisig);

        assertTrue(bd.timelock.hasRole(proposerRole, address(bd.governor)), "governor proposes");
        assertTrue(bd.timelock.hasRole(cancellerRole, address(bd.governor)), "governor cancels");
        assertFalse(bd.timelock.hasRole(proposerRole, bootstrapMultisig), "multisig stripped");
        assertFalse(bd.timelock.hasRole(cancellerRole, bootstrapMultisig), "multisig canceller stripped");
        assertTrue(bd.timelock.hasRole(cancellerRole, cancellerMultisig), "canceller seated");
        assertFalse(bd.timelock.hasRole(proposerRole, cancellerMultisig), "canceller cannot propose");
    }

    /// @notice The canceller's role is live: it cancels an operation the
    ///         Governor queued.
    function test_transition_cancellerCancelsAGovernorOperation() public {
        Deployment memory bd = _runFullDeploy(_bootstrapConfig());
        _scheduleAndExecuteTransition(bd, cancellerMultisig);

        uint256 delay = bd.timelock.getMinDelay();
        address target = address(bd.operatorRegistry);
        bytes memory payload = abi.encodeCall(bd.operatorRegistry.setCurrentTermsHash, (keccak256("dao terms")));
        vm.prank(address(bd.governor));
        bd.timelock.schedule(target, 0, payload, bytes32(0), bytes32(0), delay);
        bytes32 id = bd.timelock.hashOperation(target, 0, payload, bytes32(0), bytes32(0));

        vm.prank(cancellerMultisig);
        bd.timelock.cancel(id);
        assertFalse(bd.timelock.isOperation(id), "cancelled by the canceller");
    }

    /// @notice The canceller grant is the last leg, so when the canceller is the
    ///         bootstrap multisig itself it keeps CANCELLER_ROLE (leg 4 revokes
    ///         it, leg 5 restores it) and loses only PROPOSER_ROLE.
    function test_transition_cancellerEqualToMultisigKeepsCancellerRole() public {
        Deployment memory bd = _runFullDeploy(_bootstrapConfig());
        bytes32 proposerRole = bd.timelock.PROPOSER_ROLE();
        bytes32 cancellerRole = bd.timelock.CANCELLER_ROLE();

        _scheduleAndExecuteTransition(bd, bootstrapMultisig);

        assertTrue(bd.timelock.hasRole(proposerRole, address(bd.governor)), "governor proposes");
        assertTrue(bd.timelock.hasRole(cancellerRole, bootstrapMultisig), "multisig keeps canceller");
        assertFalse(bd.timelock.hasRole(proposerRole, bootstrapMultisig), "multisig cannot propose");
    }

    /// @notice A canceller with no code cannot be a multisig; the script refuses
    ///         to print a batch that seats it.
    function test_transitionScript_revertsOnEoaCanceller() public {
        Deployment memory bd = _runFullDeploy(_bootstrapConfig());
        TransitionToGovernor script = new TransitionToGovernor();
        vm.expectRevert(abi.encodeWithSelector(TransitionToGovernor.CancellerNotAContract.selector, address(0xCA)));
        script.transitionBatchChecked(bd.timelock, address(bd.governor), bootstrapMultisig, address(0xCA));
    }

    /// @notice The script prints raw `scheduleBatch` and `executeBatch`
    ///         calldata for the multisig to submit. Build both exactly as
    ///         `run()` does and submit them as raw calls to the Timelock.
    function test_transition_printedCalldataExecutes() public {
        Deployment memory bd = _runFullDeploy(_bootstrapConfig());
        (address[] memory t, uint256[] memory v, bytes[] memory p) = _transitionBatch(bd);
        uint256 delay = bd.timelock.getMinDelay();
        bytes memory scheduleCalldata =
            abi.encodeCall(TimelockController.scheduleBatch, (t, v, p, bytes32(0), bytes32(0), delay));
        bytes memory executeCalldata =
            abi.encodeCall(TimelockController.executeBatch, (t, v, p, bytes32(0), bytes32(0)));

        vm.prank(bootstrapMultisig);
        (bool ok,) = address(bd.timelock).call(scheduleCalldata);
        assertTrue(ok, "schedule calldata accepted");
        vm.warp(block.timestamp + delay + 1);
        // Open executor: any address submits the execute calldata.
        vm.prank(address(0xE0E));
        (ok,) = address(bd.timelock).call(executeCalldata);
        assertTrue(ok, "execute calldata accepted");

        assertTrue(bd.timelock.hasRole(bd.timelock.PROPOSER_ROLE(), address(bd.governor)), "governor proposes");
        assertTrue(bd.timelock.hasRole(bd.timelock.CANCELLER_ROLE(), cancellerMultisig), "canceller seated");
        assertFalse(bd.timelock.hasRole(bd.timelock.PROPOSER_ROLE(), bootstrapMultisig), "multisig stripped");
    }

    /// @notice Role bits are a proxy; this is the property. The Governor reaches
    ///         the Timelock through `scheduleBatch`, so pranking as the Governor
    ///         and calling it directly proves the phase withholds execution, and
    ///         that the transition restores it.
    function test_bootstrap_governorCannotScheduleUntilTransition() public {
        Deployment memory bd = _runFullDeploy(_bootstrapConfig());
        bytes32 proposerRole = bd.timelock.PROPOSER_ROLE();
        uint256 delay = bd.timelock.getMinDelay();

        address[] memory t = new address[](1);
        uint256[] memory v = new uint256[](1);
        bytes[] memory p = new bytes[](1);
        t[0] = address(bd.operatorRegistry);
        p[0] = abi.encodeCall(bd.operatorRegistry.setCurrentTermsHash, (keccak256("dao terms")));

        vm.expectRevert(
            abi.encodeWithSelector(
                IAccessControl.AccessControlUnauthorizedAccount.selector, address(bd.governor), proposerRole
            )
        );
        vm.prank(address(bd.governor));
        bd.timelock.scheduleBatch(t, v, p, bytes32(0), bytes32(0), delay);

        // After the transition the same call is authorized.
        _scheduleAndExecuteTransition(bd, cancellerMultisig);

        vm.prank(address(bd.governor));
        bd.timelock.scheduleBatch(t, v, p, bytes32(0), bytes32(0), delay);
        assertTrue(bd.timelock.isOperationPending(bd.timelock.hashOperationBatch(t, v, p, bytes32(0), bytes32(0))));
    }

    /// @notice `_assertTimelockRoleSeating` asserts `CANCELLER_ROLE` separately from
    ///         `PROPOSER_ROLE` because it is the multisig's only way to cancel its
    ///         own erroneous scheduled proposal inside the 48-hour window. This is
    ///         the rehearsal of that cancel.
    function test_bootstrap_multisigCanCancelItsOwnScheduledProposal() public {
        Deployment memory bd = _runFullDeploy(_bootstrapConfig());
        uint256 delay = bd.timelock.getMinDelay();
        address target = address(bd.operatorRegistry);
        bytes memory payload = abi.encodeCall(bd.operatorRegistry.setCurrentTermsHash, (keccak256("oops")));

        vm.prank(bootstrapMultisig);
        bd.timelock.schedule(target, 0, payload, bytes32(0), bytes32(0), delay);
        bytes32 id = bd.timelock.hashOperation(target, 0, payload, bytes32(0), bytes32(0));
        assertTrue(bd.timelock.isOperationPending(id), "scheduled");

        vm.prank(bootstrapMultisig);
        bd.timelock.cancel(id);
        assertFalse(bd.timelock.isOperation(id), "cancelled");

        // And the cancelled operation cannot then be executed once the delay elapses.
        vm.warp(block.timestamp + delay + 1);
        vm.expectPartialRevert(TimelockController.TimelockUnexpectedOperationState.selector);
        bd.timelock.execute(target, 0, payload, bytes32(0), bytes32(0));
    }

    /// @notice The deployer leg of `_assertTimelockRoleSeating`. It guards the
    ///         `_postWiringHook` surface: the deployer admins the Timelock through
    ///         phases 3-5, so a hook could grant itself scheduling power and
    ///         survive the handoff whose whole purpose is to leave it nothing.
    function test_assertNoBackDoors_revertsWhenDeployerCanSchedule() public {
        bytes32 proposerRole = d.timelock.PROPOSER_ROLE();
        vm.prank(address(d.timelock));
        d.timelock.grantRole(proposerRole, cfg.deployer);

        vm.expectRevert(
            abi.encodeWithSelector(BaseProtocolDeploy.TimelockRoleUnexpected.selector, cfg.deployer, proposerRole)
        );
        this.externalAssertNoBackDoors(cfg, d);
    }

    /// @notice `NotInBootstrapPhase` is a four-way conjunction. A half-transitioned
    ///         chain (multisig proposes but cannot cancel) pins it: with every
    ///         `&&` flipped to `||`, a fully out-of-phase state would still revert.
    function test_transitionScript_revertsOnHalfSeatedMultisig() public {
        Deployment memory bd = _runFullDeploy(_bootstrapConfig());
        // Hoisted: `vm.expectRevert` binds to the next call, and an inline
        // `new TransitionToGovernor()` would consume it on the contract creation.
        TransitionToGovernor script = new TransitionToGovernor();
        bytes32 cancellerRole = bd.timelock.CANCELLER_ROLE();
        vm.prank(address(bd.timelock));
        bd.timelock.revokeRole(cancellerRole, bootstrapMultisig);

        vm.expectRevert(
            abi.encodeWithSelector(
                TransitionToGovernor.NotInBootstrapPhase.selector, bootstrapMultisig, address(bd.governor)
            )
        );
        script.transitionBatchChecked(bd.timelock, address(bd.governor), bootstrapMultisig, cancellerMultisig);
    }

    /// @notice Cancellation must be the multisig's alone. Without this an
    ///         over-broad `CANCELLER_ROLE` grant would let any address cancel the
    ///         transition batch itself during the delay window.
    function test_bootstrap_thirdPartyCannotCancel() public {
        Deployment memory bd = _runFullDeploy(_bootstrapConfig());
        uint256 delay = bd.timelock.getMinDelay();
        address target = address(bd.operatorRegistry);
        bytes memory payload = abi.encodeCall(bd.operatorRegistry.setCurrentTermsHash, (keccak256("t")));

        vm.prank(bootstrapMultisig);
        bd.timelock.schedule(target, 0, payload, bytes32(0), bytes32(0), delay);
        bytes32 id = bd.timelock.hashOperation(target, 0, payload, bytes32(0), bytes32(0));

        vm.expectRevert(
            abi.encodeWithSelector(
                IAccessControl.AccessControlUnauthorizedAccount.selector, address(0xBAD), bd.timelock.CANCELLER_ROLE()
            )
        );
        vm.prank(address(0xBAD));
        bd.timelock.cancel(id);
    }

    /// @notice The script's precondition. Its output is signed once and is
    ///         irreversible, so each rejected state matters: a default-mode
    ///         deploy (multisig never seated) and an already-transitioned chain
    ///         must both refuse to print rather than emit a plausible batch.
    function test_transitionScript_revertsOutsideBootstrapPhase() public {
        TransitionToGovernor script = new TransitionToGovernor();

        // Default-mode deploy: the Governor already proposes, so there is no phase to end.
        vm.expectRevert(
            abi.encodeWithSelector(
                TransitionToGovernor.NotInBootstrapPhase.selector, bootstrapMultisig, address(d.governor)
            )
        );
        script.transitionBatchChecked(d.timelock, address(d.governor), bootstrapMultisig, cancellerMultisig);

        // Already transitioned: run the real batch, then re-check.
        Deployment memory bd = _runFullDeploy(_bootstrapConfig());
        _scheduleAndExecuteTransition(bd, cancellerMultisig);

        vm.expectRevert(
            abi.encodeWithSelector(
                TransitionToGovernor.NotInBootstrapPhase.selector, bootstrapMultisig, address(bd.governor)
            )
        );
        script.transitionBatchChecked(bd.timelock, address(bd.governor), bootstrapMultisig, cancellerMultisig);
    }

    /// @notice The governor argument is validated by *identity*, not by the absence of
    ///         roles. "Holds neither role" is the default state of every address, so
    ///         without this an EOA or a one-nibble typo would yield a clean-looking
    ///         batch that irreversibly hands scheduling power to a dead address.
    function test_transitionScript_revertsOnWrongGovernor() public {
        Deployment memory bd = _runFullDeploy(_bootstrapConfig());
        TransitionToGovernor script = new TransitionToGovernor();

        // An EOA: no code at all.
        vm.expectRevert(
            abi.encodeWithSelector(
                TransitionToGovernor.GovernorNotBoundToTimelock.selector, address(0xBEEF), address(0)
            )
        );
        script.transitionBatchChecked(bd.timelock, address(0xBEEF), bootstrapMultisig, cancellerMultisig);

        // A real Governor, but one bound to a different Timelock (another deploy).
        Deployment memory other = _runFullDeploy(_bootstrapConfig());
        vm.expectRevert(
            abi.encodeWithSelector(
                TransitionToGovernor.GovernorNotBoundToTimelock.selector,
                address(other.governor),
                address(other.timelock)
            )
        );
        script.transitionBatchChecked(bd.timelock, address(other.governor), bootstrapMultisig, cancellerMultisig);
    }

    /// @notice Irreversibility, the property ADR 009 § Transition promises: with its
    ///         PROPOSER_ROLE gone the multisig cannot even schedule the proposal that
    ///         would reinstate it. Nothing enforces this but the role itself, so it is
    ///         worth asserting rather than assuming.
    function test_bootstrap_transitionCannotBeUndoneByTheMultisig() public {
        Deployment memory bd = _runFullDeploy(_bootstrapConfig());
        bytes32 proposerRole = bd.timelock.PROPOSER_ROLE();

        _scheduleAndExecuteTransition(bd, cancellerMultisig);

        uint256 delay = bd.timelock.getMinDelay();
        bytes memory reinstate = abi.encodeCall(bd.timelock.grantRole, (proposerRole, bootstrapMultisig));
        vm.expectRevert(
            abi.encodeWithSelector(
                IAccessControl.AccessControlUnauthorizedAccount.selector, bootstrapMultisig, proposerRole
            )
        );
        vm.prank(bootstrapMultisig);
        bd.timelock.schedule(address(bd.timelock), 0, reinstate, bytes32(0), bytes32(0), delay);
    }

    /// @dev The batch the runbook script prints. The tests call the script rather
    ///      than rebuild the legs here: a hand-written twin is a second source of
    ///      truth, so reordering or retargeting a leg in the script would leave
    ///      every test green while changing the one artifact a multisig signs.
    ///      `transitionBatchChecked` is what `run()` calls, so its success path is
    ///      the one a multisig signs.
    function _transitionBatch(Deployment memory bd)
        internal
        returns (address[] memory targets, uint256[] memory values, bytes[] memory payloads)
    {
        return _transitionBatch(bd, cancellerMultisig);
    }

    function _transitionBatch(Deployment memory bd, address canceller)
        internal
        returns (address[] memory targets, uint256[] memory values, bytes[] memory payloads)
    {
        return new TransitionToGovernor()
            .transitionBatchChecked(bd.timelock, address(bd.governor), bootstrapMultisig, canceller);
    }

    /// @dev The bootstrap multisig schedules the transition batch, the delay
    ///      elapses, and the open executor runs it.
    function _scheduleAndExecuteTransition(Deployment memory bd, address canceller) internal {
        (address[] memory t, uint256[] memory v, bytes[] memory p) = _transitionBatch(bd, canceller);
        uint256 delay = bd.timelock.getMinDelay();
        vm.prank(bootstrapMultisig);
        bd.timelock.scheduleBatch(t, v, p, bytes32(0), bytes32(0), delay);
        vm.warp(block.timestamp + delay + 1);
        bd.timelock.executeBatch(t, v, p, bytes32(0), bytes32(0));
    }

    /// @notice Seating the deployer as the bootstrap multisig must fail the deploy.
    ///         It is a plausible slip (`BOOTSTRAP_MULTISIG=$DEPLOYER` in a shell
    ///         that already exports `DEPLOYER`) and `_assertNoBackDoors` cannot
    ///         catch it: the deployer would genuinely hold the role the invariant
    ///         asks about, while gaining standing scheduling power over a Timelock
    ///         that governs every target, irrevocably.
    function test_bootstrap_revertsWhenMultisigIsDeployer() public {
        DeployConfig memory bad = _testConfig();
        bad.bootstrapMultisig = bad.deployer;
        vm.expectRevert(abi.encodeWithSelector(BaseProtocolDeploy.BootstrapMultisigIsDeployer.selector, bad.deployer));
        this.externalRunFullDeploy(bad);
    }

    /// @notice A typo'd or dead EOA in `BOOTSTRAP_MULTISIG` would become the only
    ///         party able to schedule, with the Governor unseated, the deployer
    ///         renounced, no on-chain recovery, and a green deploy. ADR 009
    ///         § Composition specifies a multisig, so require code.
    function test_bootstrap_revertsWhenMultisigIsNotAContract() public {
        DeployConfig memory bad = _testConfig();
        bad.bootstrapMultisig = address(0xDEAD);
        vm.expectRevert(
            abi.encodeWithSelector(BaseProtocolDeploy.BootstrapMultisigNotAContract.selector, address(0xDEAD))
        );
        this.externalRunFullDeploy(bad);
    }

    // -----------------------------------------------------------------
    // Ethereum mainnet fail-fasts
    // -----------------------------------------------------------------

    /// @dev A mainnet config that passes every fail-fast.
    function _mainnetConfig() internal returns (DeployConfig memory c) {
        c = _testConfig();
        c.emergencyMultisig = address(new MockMultisig());
        c.foundation = address(new MockMultisig());
        c.bootstrapMultisig = bootstrapMultisig;
    }

    /// @notice On Ethereum mainnet the deployer key cannot be the foundation.
    function test_mainnet_revertsWhenFoundationIsDeployer() public {
        vm.chainId(1);
        DeployConfig memory bad = _mainnetConfig();
        bad.foundation = bad.deployer;
        vm.expectRevert(abi.encodeWithSelector(BaseProtocolDeploy.FoundationIsDeployer.selector, bad.deployer));
        this.externalRunFullDeploy(bad);
    }

    /// @notice On Ethereum mainnet the deployer key cannot be the initial vetter.
    function test_mainnet_revertsWhenInitialVetterIsDeployer() public {
        vm.chainId(1);
        DeployConfig memory bad = _mainnetConfig();
        bad.initialVetter = bad.deployer;
        vm.expectRevert(abi.encodeWithSelector(BaseProtocolDeploy.InitialVetterIsDeployer.selector, bad.deployer));
        this.externalRunFullDeploy(bad);
    }

    /// @notice On Ethereum mainnet the foundation must hold code.
    function test_mainnet_revertsWhenFoundationIsNotAContract() public {
        vm.chainId(1);
        DeployConfig memory bad = _mainnetConfig();
        bad.foundation = address(0xDEAD);
        vm.expectRevert(abi.encodeWithSelector(BaseProtocolDeploy.FoundationNotAContract.selector, address(0xDEAD)));
        this.externalRunFullDeploy(bad);
    }

    /// @notice A deployer that is the foundation (a testnet deploy) keeps its
    ///         one FOUNDATION_ROLE grant, and the deploy still passes every
    ///         post-deploy assertion.
    function test_testnet_deployerCanBeFoundation() public {
        DeployConfig memory c = _testConfig();
        c.foundation = c.deployer;
        Deployment memory t = this.externalRunFullDeploy(c);
        assertTrue(t.operatorRegistry.hasRole(FOUNDATION_ROLE, c.deployer));
    }

    /// @notice `_assertNoBackDoors` reverts when the deployer keeps a
    ///         transient FOUNDATION_ROLE after the handoff.
    function test_assertNoBackDoors_revertsWhenDeployerKeepsFoundationRole() public {
        vm.prank(address(d.timelock));
        d.operatorRegistry.grantRole(FOUNDATION_ROLE, cfg.deployer);
        vm.expectRevert(
            abi.encodeWithSelector(
                BaseProtocolDeploy.DeployerStillHoldsRole.selector, address(d.operatorRegistry), FOUNDATION_ROLE
            )
        );
        this.externalAssertNoBackDoors(cfg, d);
    }

    /// @notice On Ethereum mainnet the deployer key cannot be the emergency
    ///         multisig, which holds every pause and emergency role.
    function test_mainnet_revertsWhenEmergencyMultisigIsDeployer() public {
        vm.chainId(1);
        DeployConfig memory bad = _testConfig();
        bad.emergencyMultisig = bad.deployer;
        vm.expectRevert(abi.encodeWithSelector(BaseProtocolDeploy.EmergencyMultisigIsDeployer.selector, bad.deployer));
        this.externalRunFullDeploy(bad);
    }

    /// @notice On Ethereum mainnet the emergency multisig must hold code.
    function test_mainnet_revertsWhenEmergencyMultisigIsNotAContract() public {
        vm.chainId(1);
        DeployConfig memory bad = _testConfig();
        bad.emergencyMultisig = address(0xDEAD);
        vm.expectRevert(
            abi.encodeWithSelector(BaseProtocolDeploy.EmergencyMultisigNotAContract.selector, address(0xDEAD))
        );
        this.externalRunFullDeploy(bad);
    }

    /// @notice On Ethereum mainnet the deploy requires a bootstrap multisig. Without
    ///         one the Governor would be proposer at genesis with zero threshold and
    ///         quorum.
    function test_mainnet_revertsWithoutBootstrapMultisig() public {
        vm.chainId(1);
        DeployConfig memory bad = _mainnetConfig();
        bad.bootstrapMultisig = address(0);
        vm.expectRevert(BaseProtocolDeploy.BootstrapMultisigRequired.selector);
        this.externalRunFullDeploy(bad);
    }

    /// @notice On Ethereum mainnet a deploy with every required input lands in
    ///         the bootstrap phase, paying the named recipient.
    function test_mainnet_deploysWithBootstrapMultisig() public {
        vm.chainId(1);
        Deployment memory m = this.externalRunFullDeploy(_mainnetConfig());
        assertTrue(m.timelock.hasRole(m.timelock.PROPOSER_ROLE(), bootstrapMultisig));
        assertFalse(m.timelock.hasRole(m.timelock.PROPOSER_ROLE(), address(m.governor)));
        assertEq(m.router.feeRecipient(), address(0xFEE), "named recipient");
    }

    /// @notice Off mainnet `BOOTSTRAP_MULTISIG` stays optional: the default
    ///         deploy seats the Governor as proposer at genesis.
    function test_testnet_deploysWithoutBootstrapMultisig() public {
        vm.chainId(421_614);
        Deployment memory t = this.externalRunFullDeploy(_testConfig());
        assertTrue(t.timelock.hasRole(t.timelock.PROPOSER_ROLE(), address(t.governor)));
    }

    function externalRunFullDeploy(DeployConfig calldata cfgIn) external returns (Deployment memory) {
        return _runFullDeploy(cfgIn);
    }

    /// @notice `_assertNoBackDoors` must fail a bootstrap deploy whose Governor was
    ///         granted PROPOSER_ROLE anyway. Nothing else in the invariant catches it:
    ///         the target role matrix is identical in both modes, so every deployer
    ///         and hand-off check passes while DAO execution sits one delay away.
    function test_bootstrap_assertNoBackDoors_revertsWhenGovernorCanPropose() public {
        DeployConfig memory bootCfg = _bootstrapConfig();
        Deployment memory bd = _runFullDeploy(bootCfg);

        bytes32 proposerRole = bd.timelock.PROPOSER_ROLE();
        vm.prank(address(bd.timelock));
        bd.timelock.grantRole(proposerRole, address(bd.governor));

        vm.expectRevert(
            abi.encodeWithSelector(
                BaseProtocolDeploy.TimelockRoleUnexpected.selector, address(bd.governor), proposerRole
            )
        );
        this.externalAssertNoBackDoors(bootCfg, bd);
    }

    /// @notice The mirror direction on the DEFAULT path: a deploy that never seated
    ///         the Governor would ship a protocol nobody can govern.
    function test_default_assertNoBackDoors_revertsWhenGovernorCannotPropose() public {
        bytes32 proposerRole = d.timelock.PROPOSER_ROLE();
        vm.prank(address(d.timelock));
        d.timelock.revokeRole(proposerRole, address(d.governor));

        vm.expectRevert(
            abi.encodeWithSelector(BaseProtocolDeploy.TimelockRoleMissing.selector, address(d.governor), proposerRole)
        );
        this.externalAssertNoBackDoors(cfg, d);
    }

    /// @notice CANCELLER_ROLE gets the same treatment as PROPOSER_ROLE. OZ
    ///         `grantRole` does not revert on a dropped target, so a multisig
    ///         without it would be unable to cancel its own erroneous scheduled
    ///         proposal inside the 48-hour window for the whole bootstrap phase.
    function test_bootstrap_assertNoBackDoors_revertsWhenMultisigCannotCancel() public {
        DeployConfig memory bootCfg = _bootstrapConfig();
        Deployment memory bd = _runFullDeploy(bootCfg);

        bytes32 cancellerRole = bd.timelock.CANCELLER_ROLE();
        vm.prank(address(bd.timelock));
        bd.timelock.revokeRole(cancellerRole, bootstrapMultisig);

        vm.expectRevert(
            abi.encodeWithSelector(BaseProtocolDeploy.TimelockRoleMissing.selector, bootstrapMultisig, cancellerRole)
        );
        this.externalAssertNoBackDoors(bootCfg, bd);
    }

    /// @notice And the other direction: a Governor that can cancel during bootstrap
    ///         holds a scheduling power the phase withholds from it.
    function test_bootstrap_assertNoBackDoors_revertsWhenGovernorCanCancel() public {
        DeployConfig memory bootCfg = _bootstrapConfig();
        Deployment memory bd = _runFullDeploy(bootCfg);

        bytes32 cancellerRole = bd.timelock.CANCELLER_ROLE();
        vm.prank(address(bd.timelock));
        bd.timelock.grantRole(cancellerRole, address(bd.governor));

        vm.expectRevert(
            abi.encodeWithSelector(
                BaseProtocolDeploy.TimelockRoleUnexpected.selector, address(bd.governor), cancellerRole
            )
        );
        this.externalAssertNoBackDoors(bootCfg, bd);
    }

    // ZeroAddress fail-fast checks in `_deployTargets`. One test per validated
    // field: these guard against silent misconfiguration (e.g. OriginAssignment
    // granting EMERGENCY_ROLE to `address(0)` when the multisig is zero).

    function externalDeployTargets(DeployConfig calldata cfgIn) external returns (Deployment memory) {
        return _deployTargets(cfgIn, _deployTimelock(cfgIn));
    }

    function _expectZeroAddressRevert(DeployConfig memory bad, string memory field) internal {
        vm.expectRevert(abi.encodeWithSelector(BaseProtocolDeploy.ZeroAddress.selector, field));
        this.externalDeployTargets(bad);
    }

    function test_deployTargets_revertsOnZeroUsdc() public {
        DeployConfig memory bad = _testConfig();
        bad.usdc = IERC20(address(0));
        _expectZeroAddressRevert(bad, "usdc");
    }

    function test_deployTargets_revertsOnZeroEd25519Verifier() public {
        DeployConfig memory bad = _testConfig();
        bad.ed25519Verifier = IEd25519Verifier(address(0));
        _expectZeroAddressRevert(bad, "ed25519Verifier");
    }

    function test_deployTargets_revertsOnZeroDeployer() public {
        DeployConfig memory bad = _testConfig();
        bad.deployer = address(0);
        _expectZeroAddressRevert(bad, "deployer");
    }

    function test_deployTargets_revertsOnZeroEmergencyMultisig() public {
        DeployConfig memory bad = _testConfig();
        bad.emergencyMultisig = address(0);
        _expectZeroAddressRevert(bad, "emergencyMultisig");
    }

    function test_deployTargets_revertsOnZeroFoundation() public {
        DeployConfig memory bad = _testConfig();
        bad.foundation = address(0);
        _expectZeroAddressRevert(bad, "foundation");
    }

    function test_deployTargets_revertsOnZeroInitialTokenHolder() public {
        DeployConfig memory bad = _testConfig();
        bad.initialTokenHolder = address(0);
        _expectZeroAddressRevert(bad, "initialTokenHolder");
    }

    function test_deployTargets_revertsOnZeroCctpMessageTransmitter() public {
        DeployConfig memory bad = _testConfig();
        bad.cctpMessageTransmitter = IMessageTransmitterV2(address(0));
        _expectZeroAddressRevert(bad, "cctpMessageTransmitter");
    }

    function test_deployTargets_revertsOnZeroCctpTokenMessenger() public {
        DeployConfig memory bad = _testConfig();
        bad.cctpTokenMessenger = address(0);
        _expectZeroAddressRevert(bad, "cctpTokenMessenger");
    }
}
