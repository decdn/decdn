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
import { LoopbackCctp } from "../testnet/LoopbackCctp.sol";
import { Token } from "../src/Token.sol";
import { CapacityBond } from "../src/CapacityBond.sol";
import { FeeRouter } from "../src/FeeRouter.sol";
import { ContentBlacklist } from "../src/ContentBlacklist.sol";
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
///         `vm.startBroadcast` — this test runs it under the test contract's
///         own context so we can assert state without relying on a fork.
contract DeployProtocolTest is Test, BaseProtocolDeploy {
    address internal emergencyMultisig = address(0xC0DE);
    address internal initialTokenHolder = address(0xBEEF);
    /// @dev Genesis ManualVettingPolicy VETTER_ROLE holder (ADR 011).
    address internal initialVetter = address(0xDECAF);
    /// @dev ADR 009's 5-of-9 bootstrap-governance multisig, distinct from the 3-of-5
    ///      emergency multisig above. Only used by the bootstrap-mode tests.
    address internal bootstrapMultisig = address(new MockMultisig());

    Deployment internal d;
    DeployConfig internal cfg;

    function setUp() public {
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
            initialTokenHolder: initialTokenHolder,
            initialVetter: initialVetter,
            timelockDelay: 48 hours,
            // Direct-to-Timelock handoff; the ADR 009 bootstrap phase is opt-in.
            bootstrapMultisig: address(0),
            minBond: 50_000e18,
            multiaddrUpdateCooldown: 0,
            maxMultiaddrSize: 1024,
            regionStabilityWindow: 7 days,
            currentTermsHash: keccak256("decdn operator terms v1"),
            feeRouterEpochLength: 7 days,
            feeRouterWindowEpochs: 13,
            feeRouterRebateBps: 7500,
            feeRouterDeliveryFloor: 1,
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
        assertTrue(d.bond.hasRole(GOVERNANCE_ROLE, tl), "bond gov");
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
        assertFalse(d.bond.hasRole(DEFAULT_ADMIN_ROLE, tl), "bond admin master key");
        assertFalse(d.blacklist.hasRole(DEFAULT_ADMIN_ROLE, tl), "blacklist admin master key");
        assertFalse(d.registry.hasRole(DEFAULT_ADMIN_ROLE, tl), "registry admin master key");
        assertFalse(d.originAssignment.hasRole(DEFAULT_ADMIN_ROLE, tl), "originAssignment admin master key");
        assertFalse(d.vettingPolicy.hasRole(DEFAULT_ADMIN_ROLE, tl), "vettingPolicy admin master key");
    }

    // #2028 — the rotatable off-chain-key roles are re-homed to GOVERNANCE_ROLE
    // admin so a compromised key can be rotated out via a timelocked proposal even
    // after DEFAULT_ADMIN_ROLE is renounced. GOVERNANCE_ROLE itself stays under the
    // now-unheld DEFAULT_ADMIN_ROLE — frozen, so no new governance key can be minted.
    function test_roleMatrix_rotatableRolesAdminedByGovernance() public view {
        assertEq(d.bond.getRoleAdmin(d.bond.PAUSER_ROLE()), GOVERNANCE_ROLE, "bond pauser admin");
        assertEq(d.router.getRoleAdmin(d.router.PAUSER_ROLE()), GOVERNANCE_ROLE, "router pauser admin");
        assertEq(
            d.blacklist.getRoleAdmin(d.blacklist.EMERGENCY_MULTISIG_ROLE()),
            GOVERNANCE_ROLE,
            "blacklist emergency admin"
        );
        // GOVERNANCE_ROLE is frozen: its admin is the renounced DEFAULT_ADMIN_ROLE.
        assertEq(d.router.getRoleAdmin(GOVERNANCE_ROLE), DEFAULT_ADMIN_ROLE, "governance role frozen");
    }

    // #2028 acceptance — no new GOVERNANCE_ROLE holder can be minted post-handoff.
    // Its admin is the renounced DEFAULT_ADMIN_ROLE, so even the Timelock's own
    // grantRole reverts. This is the lever that turns a transient, vote-gated,
    // timelock-delayed capture into a permanent one, and it is now closed: a captor
    // cannot hand itself a standing key that bypasses the vote+delay envelope.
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
    // Timelock holds GOVERNANCE_ROLE, which admins PAUSER_ROLE, so governance can
    // seat a new pauser and evict the old one (here direct-from-Timelock; in
    // production the same calls run through a 48h proposal). This is why option A
    // (freeze everything) was rejected: it would strand a rogue pauser in place.
    function test_2028_pauserRotatableByGovernance() public {
        address newPauser = address(0xBEEF);
        bytes32 pauser = d.router.PAUSER_ROLE();
        vm.startPrank(address(d.timelock));
        d.router.grantRole(pauser, newPauser);
        d.router.revokeRole(pauser, emergencyMultisig);
        vm.stopPrank();
        assertTrue(d.router.hasRole(pauser, newPauser), "new pauser seated");
        assertFalse(d.router.hasRole(pauser, emergencyMultisig), "old pauser evicted");
    }

    function test_roleMatrix_deployerHoldsNoRoleAnywhere() public view {
        address dep = cfg.deployer;
        assertFalse(d.router.hasRole(GOVERNANCE_ROLE, dep), "router gov back door");
        assertFalse(d.bond.hasRole(GOVERNANCE_ROLE, dep), "bond gov back door");
        assertFalse(d.blacklist.hasRole(GOVERNANCE_ROLE, dep), "blacklist gov back door");
        assertFalse(d.registry.hasRole(GOVERNANCE_ROLE, dep), "registry gov back door");

        assertFalse(d.router.hasRole(DEFAULT_ADMIN_ROLE, dep), "router admin back door");
        assertFalse(d.bond.hasRole(DEFAULT_ADMIN_ROLE, dep), "bond admin back door");
        assertFalse(d.blacklist.hasRole(DEFAULT_ADMIN_ROLE, dep), "blacklist admin back door");
        assertFalse(d.registry.hasRole(DEFAULT_ADMIN_ROLE, dep), "registry admin back door");

        assertFalse(d.timelock.hasRole(DEFAULT_ADMIN_ROLE, dep), "timelock admin back door");
    }

    function test_roleMatrix_emergencyMultisigGrants() public view {
        assertTrue(d.blacklist.hasRole(d.blacklist.EMERGENCY_MULTISIG_ROLE(), emergencyMultisig), "blacklist emergency");
    }

    // The emergency multisig must hold PAUSER_ROLE on every deployed Pausable
    // target at the end of deploy (ADR 016 § Role Inventory). No constructor
    // grants it, so a missing wiring step would leave the protocol with no live
    // pauser until a 48h-delayed governance proposal — the failure this guards.
    function test_roleMatrix_pauserIsEmergencyMultisig() public view {
        assertTrue(d.bond.hasRole(d.bond.PAUSER_ROLE(), emergencyMultisig), "bond pauser");
        assertTrue(d.router.hasRole(d.router.PAUSER_ROLE(), emergencyMultisig), "router pauser");
    }

    // Holding PAUSER_ROLE is necessary but not sufficient — prove the deployed
    // multisig can ACTUALLY pause and that a whenNotPaused entrypoint then
    // reverts. A regression that gated pause() on the wrong role would still pass
    // the hasRole matrix above but fail here. `declareMbps` is a clean
    // whenNotPaused-only entrypoint (no token/approval prerequisites).
    function test_emergencyMultisig_canPauseAndBlockEntrypoint() public {
        vm.prank(emergencyMultisig);
        d.bond.pause();
        assertTrue(d.bond.paused(), "bond paused by multisig");

        vm.expectRevert(Pausable.EnforcedPause.selector);
        d.bond.declareMbps(100);

        vm.prank(emergencyMultisig);
        d.bond.unpause();
        assertFalse(d.bond.paused(), "bond unpaused by multisig");
    }

    // -----------------------------------------------------------------
    // Cross-contract wiring (ADR 016 § Post-Deployment Initialization)
    // -----------------------------------------------------------------

    function test_crossContractWiring_capacityBondPeerRoles() public view {
        assertTrue(d.bond.hasRole(d.bond.BLACKLIST_ROLE(), address(d.blacklist)), "blacklist to bond eject");
    }

    // Peer wiring for the three contracts added in #452. Lives in the canonical
    // role-matrix test (not only the E2E lifecycle test) so a wiring regression
    // fails here independently of the heavier E2E flow.
    function test_crossContractWiring_newContractPeerRoles() public view {
        assertEq(address(d.sweepReceiver.feeRouter()), address(d.router), "sweepReceiver deposits into router");
        assertEq(address(d.sweepReceiver.usdc()), address(cfg.usdc), "sweepReceiver usdc binding");
        assertEq(address(d.router.capacityBond()), address(d.bond), "router capacityBond binding");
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
    /// role's admin (GOVERNANCE_ROLE) hands off to the Timelock, so governance —
    /// not the deployer — controls the vetter set after the handoff.
    function test_manualVettingPolicy_vetterSeatedAndGovernedByTimelock() public view {
        bytes32 vetterRole = d.vettingPolicy.VETTER_ROLE();
        assertTrue(d.vettingPolicy.hasRole(vetterRole, initialVetter), "genesis vetter holds VETTER_ROLE");
        assertFalse(d.vettingPolicy.hasRole(vetterRole, address(this)), "deployer is not a vetter");
        assertEq(d.vettingPolicy.getRoleAdmin(vetterRole), GOVERNANCE_ROLE, "GOVERNANCE_ROLE admins the vetter set");
        assertTrue(d.vettingPolicy.hasRole(GOVERNANCE_ROLE, address(d.timelock)), "Timelock governs the vetting policy");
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
        // after the delay. Standard OZ pattern — the privileged step is the
        // 48h schedule (ADR 009), not the execute call.
        assertTrue(d.timelock.hasRole(d.timelock.EXECUTOR_ROLE(), address(0)), "open executor");
    }

    // FeeRouter launch state.

    function test_feeRouter_launchSplit() public view {
        assertEq(d.router.rebateBps(), cfg.feeRouterRebateBps, "rebate share at launch");
        assertEq(d.router.deliveryFloor(), cfg.feeRouterDeliveryFloor, "delivery floor at launch");
    }

    function test_feeRouter_treasuryIsTimelock() public view {
        // ADR 016 § Deployment Order step 6: the treasury bucket is
        // Timelock-custodied. The script deploys the Timelock first precisely so
        // its address can seed FeeRouter's treasury, not an external EOA.
        assertEq(d.router.treasury(), address(d.timelock), "router.treasury == timelock");
    }

    function test_token_initialHolderHoldsFullSupply() public view {
        assertEq(d.token.balanceOf(initialTokenHolder), d.token.TOTAL_SUPPLY(), "initial holder");
        assertEq(d.token.totalSupply(), 1_000_000_000e18, "total supply");
    }

    // Negative test: `_assertNoBackDoors` must REVERT if the handoff is
    // incomplete. Without this guarantee, the script silently succeeds even
    // when the deployer keeps god-mode on a target — the failure mode #694
    // closes.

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
        // so we route through `this.<external wrapper>` instead of calling the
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

    // Negative test: `_assertPeerRolesWired` must REVERT when a peer role grant
    // did not land. Proves the post-deploy PeerRoleNotWired guard is real, not a
    // no-op. Routed through an external wrapper because `vm.expectRevert` only
    // catches reverts at external-call boundaries.
    //
    // Every other peer role is granted; only the blacklist's BLACKLIST_ROLE on
    // CapacityBond is skipped, which is the exact gap the guard exists to catch.
    function test_assertPeerRolesWired_revertsWhenBlacklistEjectorUnwired() public {
        DeployConfig memory cfg2 = _testConfig();
        Deployment memory d2 = _deployTargets(cfg2, _deployTimelock(cfg2));
        _deployGovernor(cfg2, d2);
        // Deployer still holds the admin roles (handoff skipped).
        vm.startPrank(cfg2.deployer);
        d2.blacklist.grantRole(d2.blacklist.EMERGENCY_MULTISIG_ROLE(), cfg2.emergencyMultisig);
        d2.bond.grantRole(d2.bond.PAUSER_ROLE(), cfg2.emergencyMultisig);
        d2.router.grantRole(d2.router.PAUSER_ROLE(), cfg2.emergencyMultisig);
        vm.stopPrank();
        vm.expectRevert(
            abi.encodeWithSelector(
                BaseProtocolDeploy.PeerRoleNotWired.selector,
                address(d2.bond),
                d2.bond.BLACKLIST_ROLE(),
                address(d2.blacklist)
            )
        );
        this.externalAssertPeerRolesWired(cfg2, d2);
    }

    function externalAssertPeerRolesWired(DeployConfig calldata cfg2, Deployment calldata d2) external view {
        _assertPeerRolesWired(cfg2, d2);
    }

    // Negative test for the OTHER half of the symmetric guard: a handoff that
    // revoked the deployer but failed to grant the Timelock leaves a contract
    // ungoverned. The handoff is skipped and the deployer revokes its own
    // GOVERNANCE_ROLE on the router, so the back-door checks pass and
    // `GovernanceNotHandedOff` must fire — proving the positive assertion is real,
    // not a no-op.
    function test_assertNoBackDoors_revertsWhenTimelockMissingRole() public {
        DeployConfig memory cfg2 = _testConfig();
        Deployment memory d2 = _deployTargets(cfg2, _deployTimelock(cfg2));
        _deployGovernor(cfg2, d2);
        _wireCrossContractRoles(cfg2, d2);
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

    // Negative test: `_assertNoBackDoors` must REVERT when a target lets
    // GOVERNANCE_ROLE be renounced. A plain AccessControl stands in for the
    // registry; every other handoff property holds on it.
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
    // phase changes exactly one thing — who may SCHEDULE through the Timelock —
    // because the Timelock holds GOVERNANCE_ROLE on the targets in both modes, so
    // the 48h delay applies to the multisig's changes too. That makes the target
    // role matrix identical across modes and means these tests, not the matrix
    // above, are the only thing standing between a bootstrap deploy and a Governor
    // that can already propose against a thin operator set.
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

    /// @notice The role matrix on the targets is deliberately IDENTICAL to the
    ///         default deploy — that is what keeps the 48-hour delay on every
    ///         bootstrap-phase parameter change (ADR 009 § Capabilities). A design
    ///         that gave the multisig GOVERNANCE_ROLE directly would pass every other
    ///         assertion in this file while letting it act instantly.
    function test_bootstrap_timelockStillHoldsGovernanceOnTargets() public {
        Deployment memory bd = _runFullDeploy(_bootstrapConfig());
        address tl = address(bd.timelock);
        assertTrue(bd.router.hasRole(GOVERNANCE_ROLE, tl), "router gov");
        assertTrue(bd.bond.hasRole(GOVERNANCE_ROLE, tl), "bond gov");
        assertTrue(bd.blacklist.hasRole(GOVERNANCE_ROLE, tl), "blacklist gov");
        // DEFAULT_ADMIN_ROLE is renounced in both modes (#2028) — no master key.
        assertFalse(bd.blacklist.hasRole(DEFAULT_ADMIN_ROLE, tl), "blacklist admin master key");
        // And the multisig holds nothing directly, so it cannot bypass the delay.
        assertFalse(bd.router.hasRole(GOVERNANCE_ROLE, bootstrapMultisig), "multisig has no direct gov");
        assertFalse(bd.bond.hasRole(DEFAULT_ADMIN_ROLE, bootstrapMultisig), "multisig has no direct admin");
    }

    function test_bootstrap_deployerHoldsNoRoleAnywhere() public {
        DeployConfig memory bootCfg = _bootstrapConfig();
        Deployment memory bd = _runFullDeploy(bootCfg);
        address dep = bootCfg.deployer;
        assertFalse(bd.router.hasRole(GOVERNANCE_ROLE, dep), "router gov back door");
        assertFalse(bd.router.hasRole(DEFAULT_ADMIN_ROLE, dep), "router admin back door");
        assertFalse(bd.bond.hasRole(GOVERNANCE_ROLE, dep), "bond gov back door");
        assertFalse(bd.timelock.hasRole(DEFAULT_ADMIN_ROLE, dep), "timelock admin back door");
        assertFalse(bd.timelock.hasRole(bd.timelock.PROPOSER_ROLE(), dep), "deployer cannot propose");
    }

    /// @notice The delay is the point: a bootstrap-phase parameter change must be
    ///         scheduled and waited out, not executed on the spot.
    function test_bootstrap_multisigChangesAreTimelocked() public {
        Deployment memory bd = _runFullDeploy(_bootstrapConfig());
        bytes memory payload = abi.encodeCall(bd.bond.setCurrentTermsHash, (keccak256("terms v2")));

        // Hoisted: a nested read inside the argument list would consume the
        // `vm.prank` before the pranked call ever runs.
        uint256 delay = bd.timelock.getMinDelay();
        vm.prank(bootstrapMultisig);
        bd.timelock.schedule(address(bd.bond), 0, payload, bytes32(0), bytes32(0), delay);

        // Not yet — the whole safeguard is that the operator set can see it coming.
        vm.expectPartialRevert(TimelockController.TimelockUnexpectedOperationState.selector);
        bd.timelock.execute(address(bd.bond), 0, payload, bytes32(0), bytes32(0));

        vm.warp(block.timestamp + delay + 1);
        bd.timelock.execute(address(bd.bond), 0, payload, bytes32(0), bytes32(0));
        assertEq(bd.bond.currentTermsHash(), keccak256("terms v2"), "change landed after the delay");
    }

    /// @notice The end-to-end ADR 009 lifecycle: the multisig schedules the batch
    ///         `script/TransitionToGovernor.s.sol` prints, and once it executes the
    ///         Governor proposes and the multisig can never schedule again.
    function test_bootstrap_transitionBatchSwapsTheProposer() public {
        Deployment memory bd = _runFullDeploy(_bootstrapConfig());
        bytes32 proposerRole = bd.timelock.PROPOSER_ROLE();
        bytes32 cancellerRole = bd.timelock.CANCELLER_ROLE();

        (address[] memory targets, uint256[] memory values, bytes[] memory payloads) = _transitionBatch(bd);

        uint256 delay = bd.timelock.getMinDelay();
        vm.prank(bootstrapMultisig);
        bd.timelock.scheduleBatch(targets, values, payloads, bytes32(0), bytes32(0), delay);
        vm.warp(block.timestamp + delay + 1);
        bd.timelock.executeBatch(targets, values, payloads, bytes32(0), bytes32(0));

        assertTrue(bd.timelock.hasRole(proposerRole, address(bd.governor)), "governor proposes");
        assertTrue(bd.timelock.hasRole(cancellerRole, address(bd.governor)), "governor cancels");
        assertFalse(bd.timelock.hasRole(proposerRole, bootstrapMultisig), "multisig stripped");
        assertFalse(bd.timelock.hasRole(cancellerRole, bootstrapMultisig), "multisig canceller stripped");
    }

    /// @notice Role bits are a proxy; this is the property. `GovernorTimelockControl`
    ///         reaches the Timelock through `scheduleBatch`, so pranking as the
    ///         Governor and calling it directly proves the phase actually withholds
    ///         execution — and that the transition restores it. (The Governor's own
    ///         propose/vote state machine is covered in default mode by
    ///         `GovernanceLifecycle.t.sol`; what is bootstrap-specific is exactly this
    ///         one authorization edge.)
    function test_bootstrap_governorCannotScheduleUntilTransition() public {
        Deployment memory bd = _runFullDeploy(_bootstrapConfig());
        bytes32 proposerRole = bd.timelock.PROPOSER_ROLE();
        uint256 delay = bd.timelock.getMinDelay();

        address[] memory t = new address[](1);
        uint256[] memory v = new uint256[](1);
        bytes[] memory p = new bytes[](1);
        t[0] = address(bd.bond);
        p[0] = abi.encodeCall(bd.bond.setCurrentTermsHash, (keccak256("dao terms")));

        vm.expectRevert(
            abi.encodeWithSelector(
                IAccessControl.AccessControlUnauthorizedAccount.selector, address(bd.governor), proposerRole
            )
        );
        vm.prank(address(bd.governor));
        bd.timelock.scheduleBatch(t, v, p, bytes32(0), bytes32(0), delay);

        // After the transition the same call is authorized.
        (address[] memory bt, uint256[] memory bv, bytes[] memory bp) = _transitionBatch(bd);
        vm.prank(bootstrapMultisig);
        bd.timelock.scheduleBatch(bt, bv, bp, bytes32(0), bytes32(0), delay);
        vm.warp(block.timestamp + delay + 1);
        bd.timelock.executeBatch(bt, bv, bp, bytes32(0), bytes32(0));

        vm.prank(address(bd.governor));
        bd.timelock.scheduleBatch(t, v, p, bytes32(0), bytes32(0), delay);
        assertTrue(bd.timelock.isOperationPending(bd.timelock.hashOperationBatch(t, v, p, bytes32(0), bytes32(0))));
    }

    /// @notice `_assertTimelockRoleSeating` asserts `CANCELLER_ROLE` separately from
    ///         `PROPOSER_ROLE` on the argument that it is the multisig's only way to
    ///         cancel its own erroneous scheduled proposal inside the 48-hour window.
    ///         Every other assertion reads the role bit; this is the rehearsal that
    ///         argument describes.
    function test_bootstrap_multisigCanCancelItsOwnScheduledProposal() public {
        Deployment memory bd = _runFullDeploy(_bootstrapConfig());
        uint256 delay = bd.timelock.getMinDelay();
        bytes memory payload = abi.encodeCall(bd.bond.setCurrentTermsHash, (keccak256("oops")));

        vm.prank(bootstrapMultisig);
        bd.timelock.schedule(address(bd.bond), 0, payload, bytes32(0), bytes32(0), delay);
        bytes32 id = bd.timelock.hashOperation(address(bd.bond), 0, payload, bytes32(0), bytes32(0));
        assertTrue(bd.timelock.isOperationPending(id), "scheduled");

        vm.prank(bootstrapMultisig);
        bd.timelock.cancel(id);
        assertFalse(bd.timelock.isOperation(id), "cancelled");

        // And the cancelled operation cannot then be executed once the delay elapses.
        vm.warp(block.timestamp + delay + 1);
        vm.expectPartialRevert(TimelockController.TimelockUnexpectedOperationState.selector);
        bd.timelock.execute(address(bd.bond), 0, payload, bytes32(0), bytes32(0));
    }

    /// @notice The deployer leg of `_assertTimelockRoleSeating`, which had no test —
    ///         delete those three lines and everything else still passes. It guards
    ///         the `_postWiringHook` surface: the deployer admins the Timelock through
    ///         phases 3-5, so a future hook could grant itself scheduling power and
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

    /// @notice `NotInBootstrapPhase` is a four-way conjunction, and both prior tests
    ///         used states that are FULLY out of phase — so every `&&` could flip to
    ///         `||` and they would still pass. A half-transitioned chain (multisig
    ///         proposes but cannot cancel) is the state the guard's own comment says
    ///         costs the operator signal, and it is what pins the conjunction.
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
        script.transitionBatchChecked(bd.timelock, address(bd.governor), bootstrapMultisig);
    }

    /// @notice Cancellation must be the multisig's alone. The positive half proves it
    ///         can; without this an over-broad `CANCELLER_ROLE` grant would let any
    ///         address cancel the transition batch itself during the delay window.
    function test_bootstrap_thirdPartyCannotCancel() public {
        Deployment memory bd = _runFullDeploy(_bootstrapConfig());
        uint256 delay = bd.timelock.getMinDelay();
        bytes memory payload = abi.encodeCall(bd.bond.setCurrentTermsHash, (keccak256("t")));

        vm.prank(bootstrapMultisig);
        bd.timelock.schedule(address(bd.bond), 0, payload, bytes32(0), bytes32(0), delay);
        bytes32 id = bd.timelock.hashOperation(address(bd.bond), 0, payload, bytes32(0), bytes32(0));

        vm.expectRevert(
            abi.encodeWithSelector(
                IAccessControl.AccessControlUnauthorizedAccount.selector, address(0xBAD), bd.timelock.CANCELLER_ROLE()
            )
        );
        vm.prank(address(0xBAD));
        bd.timelock.cancel(id);
    }

    /// @notice The script's precondition, which had no coverage at all. Its output is
    ///         signed once and is irreversible, so each rejected state matters: a
    ///         default-mode deploy (multisig never seated) and an already-transitioned
    ///         chain must both refuse to print rather than emit a plausible batch.
    function test_transitionScript_revertsOutsideBootstrapPhase() public {
        TransitionToGovernor script = new TransitionToGovernor();

        // Default-mode deploy: the Governor already proposes, so there is no phase to end.
        vm.expectRevert(
            abi.encodeWithSelector(
                TransitionToGovernor.NotInBootstrapPhase.selector, bootstrapMultisig, address(d.governor)
            )
        );
        script.transitionBatchChecked(d.timelock, address(d.governor), bootstrapMultisig);

        // Already transitioned: run the real batch, then re-check.
        Deployment memory bd = _runFullDeploy(_bootstrapConfig());
        (address[] memory t, uint256[] memory v, bytes[] memory p) = _transitionBatch(bd);
        uint256 delay = bd.timelock.getMinDelay();
        vm.prank(bootstrapMultisig);
        bd.timelock.scheduleBatch(t, v, p, bytes32(0), bytes32(0), delay);
        vm.warp(block.timestamp + delay + 1);
        bd.timelock.executeBatch(t, v, p, bytes32(0), bytes32(0));

        vm.expectRevert(
            abi.encodeWithSelector(
                TransitionToGovernor.NotInBootstrapPhase.selector, bootstrapMultisig, address(bd.governor)
            )
        );
        script.transitionBatchChecked(bd.timelock, address(bd.governor), bootstrapMultisig);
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
        script.transitionBatchChecked(bd.timelock, address(0xBEEF), bootstrapMultisig);

        // A real Governor — but one bound to a different Timelock (another deploy).
        Deployment memory other = _runFullDeploy(_bootstrapConfig());
        vm.expectRevert(
            abi.encodeWithSelector(
                TransitionToGovernor.GovernorNotBoundToTimelock.selector,
                address(other.governor),
                address(other.timelock)
            )
        );
        script.transitionBatchChecked(bd.timelock, address(other.governor), bootstrapMultisig);
    }

    /// @notice Irreversibility, the property ADR 009 § Transition promises: with its
    ///         PROPOSER_ROLE gone the multisig cannot even schedule the proposal that
    ///         would reinstate it. Nothing enforces this but the role itself, so it is
    ///         worth asserting rather than assuming.
    function test_bootstrap_transitionCannotBeUndoneByTheMultisig() public {
        Deployment memory bd = _runFullDeploy(_bootstrapConfig());
        bytes32 proposerRole = bd.timelock.PROPOSER_ROLE();

        (address[] memory targets, uint256[] memory values, bytes[] memory payloads) = _transitionBatch(bd);
        uint256 delay = bd.timelock.getMinDelay();
        vm.prank(bootstrapMultisig);
        bd.timelock.scheduleBatch(targets, values, payloads, bytes32(0), bytes32(0), delay);
        vm.warp(block.timestamp + delay + 1);
        bd.timelock.executeBatch(targets, values, payloads, bytes32(0), bytes32(0));

        bytes memory reinstate = abi.encodeCall(bd.timelock.grantRole, (proposerRole, bootstrapMultisig));
        vm.expectRevert(
            abi.encodeWithSelector(
                IAccessControl.AccessControlUnauthorizedAccount.selector, bootstrapMultisig, proposerRole
            )
        );
        vm.prank(bootstrapMultisig);
        bd.timelock.schedule(address(bd.timelock), 0, reinstate, bytes32(0), bytes32(0), delay);
    }

    /// @dev The batch the runbook script actually prints. Calling the script rather
    ///      than rebuilding the four legs here is deliberate: a hand-written twin is a
    ///      second source of truth, so reordering or retargeting a leg in the script
    ///      would leave every test green while changing the one artifact a multisig
    ///      signs. Duplication does not make drift review-visible — it hides it.
    function _transitionBatch(Deployment memory bd)
        internal
        returns (address[] memory targets, uint256[] memory values, bytes[] memory payloads)
    {
        // `transitionBatchChecked`, not `transitionBatch`: the checked wrapper is what
        // `run()` calls, so its success path is what a multisig actually signs. The
        // unchecked variant would leave that path executed by nothing.
        return new TransitionToGovernor().transitionBatchChecked(bd.timelock, address(bd.governor), bootstrapMultisig);
    }

    /// @notice Seating the deployer as the bootstrap multisig must fail the deploy,
    ///         not merely be discouraged. It is a plausible slip (`BOOTSTRAP_MULTISIG=$DEPLOYER`
    ///         in a shell that already exports `DEPLOYER`) and `_assertNoBackDoors`
    ///         cannot catch it — the deployer would genuinely hold the role the
    ///         invariant asks about, while gaining standing scheduling power over a
    ///         Timelock that governs every target, irrevocably.
    function test_bootstrap_revertsWhenMultisigIsDeployer() public {
        DeployConfig memory bad = _testConfig();
        bad.bootstrapMultisig = bad.deployer;
        vm.expectRevert(abi.encodeWithSelector(BaseProtocolDeploy.BootstrapMultisigIsDeployer.selector, bad.deployer));
        this.externalRunFullDeploy(bad);
    }

    /// @notice A typo'd or dead EOA in `BOOTSTRAP_MULTISIG` would become the only
    ///         party able to schedule — Governor unseated, deployer renounced — with
    ///         no on-chain recovery and a green deploy. ADR 009 § Composition
    ///         specifies a multisig, so require code.
    function test_bootstrap_revertsWhenMultisigIsNotAContract() public {
        DeployConfig memory bad = _testConfig();
        bad.bootstrapMultisig = address(0xDEAD);
        vm.expectRevert(
            abi.encodeWithSelector(BaseProtocolDeploy.BootstrapMultisigNotAContract.selector, address(0xDEAD))
        );
        this.externalRunFullDeploy(bad);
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
        DeployConfig memory bad = _testConfig();
        bad.emergencyMultisig = address(new MockMultisig());
        vm.expectRevert(BaseProtocolDeploy.BootstrapMultisigRequired.selector);
        this.externalRunFullDeploy(bad);
    }

    /// @notice On Ethereum mainnet a deploy with both multisigs set lands in the
    ///         bootstrap phase: the multisig proposes and the Governor cannot.
    function test_mainnet_deploysWithBootstrapMultisig() public {
        vm.chainId(1);
        DeployConfig memory good = _testConfig();
        good.emergencyMultisig = address(new MockMultisig());
        good.bootstrapMultisig = bootstrapMultisig;
        Deployment memory m = this.externalRunFullDeploy(good);
        assertTrue(m.timelock.hasRole(m.timelock.PROPOSER_ROLE(), bootstrapMultisig));
        assertFalse(m.timelock.hasRole(m.timelock.PROPOSER_ROLE(), address(m.governor)));
    }

    /// @notice Off mainnet `BOOTSTRAP_MULTISIG` stays optional: the default deploy
    ///         seats the Governor as proposer at genesis.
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

    /// @notice CANCELLER_ROLE gets the same treatment as PROPOSER_ROLE. It is granted
    ///         on the line after the proposer grant and moved by the same transition
    ///         batch, so it is exactly the kind of coupled-by-convention wiring that
    ///         drifts silently — OZ `grantRole` does not revert on a dropped target.
    ///         A multisig without it cannot cancel its own erroneous scheduled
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
    // field — these guard against silent misconfiguration (e.g. ContentBlacklist
    // granting EMERGENCY_MULTISIG_ROLE to `address(0)` when the multisig is zero).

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
