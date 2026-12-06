//! `alloy::sol!` bindings for the contract write/setup surface the fixtures
//! drive, which the production `decdn-incentive` bindings (read/seller-only)
//! deliberately omit.
//!
//! The pool surface — `openPool`, `getPool`, `getAuthorization`, `getWatermark`,
//! `ownerPoolNonce`, the `Pool`/`Authorization`/`Lane` structs, and the
//! `PoolOpened`/`PoolRedeemed` events — is reused from
//! [`decdn_incentive::payment_pool::PaymentPool`] (the same ABI the runtime
//! decodes) rather than re-declared, so the load-bearing pool layout has a
//! single source of truth. Everything here is buyer/operator/publisher setup
//! the production binding does not add on top.

// The `sol!`-generated bindings use patterns the workspace clippy denies (raw
// indexing into ABI fixed-size byte arrays, `unwrap` on infallible
// conversions). These allows scope the relaxation to this module only.
#![allow(
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic,
    clippy::unwrap_used,
    clippy::pub_underscore_fields,
    clippy::missing_docs_in_private_items,
    clippy::too_many_arguments,
    missing_debug_implementations,
    missing_docs,
    non_snake_case,
    non_camel_case_types
)]

// Reuse the production pool binding for the `Pool`/`Authorization`/`Lane`
// structs + reads (`getPool`/`getAuthorization`/`getWatermark`) and the
// owner/redeemer writes (`openPool`/`topUp`/`redeemMany`).
pub use decdn_incentive::payment_pool::PaymentPool;
// Reuse the node-side ContentBlacklist binding (read view + membership events +
// governance add/remove writes) — same ABI the runtime watcher decodes.
pub use decdn_incentive::content_blacklist::ContentBlacklist;

alloy::sol! {
    /// Mintable ERC-20 surface (mock USDC + the participation TOKEN). `mint` exists
    /// only on the test MintableUSDC and on Token-with-a-minter; the fixtures
    /// fund accounts through it.
    #[sol(rpc)]
    contract Erc20 {
        function mint(address to, uint256 amount) external;
        function approve(address spender, uint256 amount) external returns (bool);
        function transfer(address to, uint256 amount) external returns (bool);
        function balanceOf(address account) external view returns (uint256);
        // TOKEN supply: the burn rate is `k × totalSupply / 1e18`.
        function totalSupply() external view returns (uint256);
    }

    /// `OperatorRegistry` operator-onboarding writes, deposit writes and
    /// participation reads.
    #[sol(rpc)]
    contract OperatorRegistry {
        function fund(address operator, uint256 amount) external;
        function withdraw(uint256 amount, address to) external;
        function rejoin() external;
        function pause() external;
        // The burn share per Mbps per epoch (18 decimals), and the governance
        // step that scales it from the next epoch.
        function k() external view returns (uint256);
        function scaleK(uint256 bps, uint64 epoch) external;
        // The cumulative rate index `I(epoch)`; an epoch not yet appended is
        // projected at the live rate.
        function cumulativeRate(uint64 epoch) external view returns (uint256);
        // The capacity the operator pays for in `epoch`, which also clamps
        // its `FeeRouter` credit for that epoch.
        function declaredMbpsAtEpoch(address operator, uint64 epoch) external view returns (uint256);
        /// `scaleK` named an epoch other than the current one.
        error WrongEpoch(uint64 named, uint64 current);
        /// `scaleK` would leave `k` outside 50%-120% of its value at the
        /// start of the epoch.
        error KStepOutOfBounds(uint256 newK, uint256 kAtEpochStart);
        function currentTermsHash() external view returns (bytes32);
        function registerNode(
            bytes32 nodeId,
            bytes multiaddrs,
            string regionHint,
            bytes32 termsHash,
            bytes ed25519Signature
        ) external;
        // Participates in the current epoch: registered, with a deposit that
        // covers this epoch's burn.
        function isActive(address operator) external view returns (bool);
        function isParticipating(address operator, uint64 epoch) external view returns (bool);
        // Raw registered-set membership (#1359, G-NODE-06's exit leg). `active`
        // here is `_nodes[operator].active` alone, the flag `deregisterNode`
        // gates on, unlike `isActive`, which also requires a run covering the
        // current epoch. Only `active` is read; the rest of the
        // struct is declared because the ABI decode needs the full shape.
        struct NodeInfo {
            bytes32 nodeId;
            address ethAddress;
            bool active;
            uint64 lastMultiaddrUpdate;
            bytes multiaddrs;
            string regionHint;
        }
        function getNodeByAddress(address ethAddress) external view returns (NodeInfo memory);
        function registrationNonce(bytes32 nodeId) external view returns (uint64);
        // Key-rotation surface (#1034, G-NODE-07). The two raw mappings are
        // what the journey asserts on, and they are read directly rather than
        // through `nodeIdOf`/`isActiveNode` because a rotation swaps the binding
        // alone — an assertion routed through a liveness-aware helper would not
        // be testing the binding.
        function nodeIdToAddress(bytes32 nodeId) external view returns (address);
        function addressToNodeId(address operator) external view returns (bytes32);
        function deregisterNode() external;
        function updateRegion(string newRegion) external;
        function declareMbps(uint256 mbps) external;
        function declaredMbps(address operator) external view returns (uint256);
        // The deposit after the charges due through the current epoch.
        function projectedDeposit(address operator) external view returns (uint256);
        // The burn per Mbps for the current epoch (TOKEN base units).
        function currentRate() external view returns (uint256);
        // `max(declaredMbps, floor)`: the capacity the operator pays for.
        function effectiveMbps(address operator) external view returns (uint256);
        function minDeclaredMbps() external view returns (uint256);
        // First epoch of the current run, `0` while none runs. It anchors the
        // Governor tenure ramp; an iroh-key rotation keeps it and an
        // Ethereum-key migration restarts it at the migration epoch (G-NODE-07).
        function participatingSince(address operator) external view returns (uint64);
        function migratedTo(address operator) external view returns (address);
        // Onboarding negatives (#1030, G-NODE-01). Declared so a reverted
        // `registerNode` decodes to a *named* error rather than an opaque
        // selector, and so `crate::assert::expect_revert_anyhow` can match on
        // `E::SELECTOR`, compiler-checked against the ABI instead of a
        // hand-copied hex literal.
        /// Someone else's address already owns this node id: the one-to-one
        /// binding rule. `currentOwner` names the operator that holds it.
        error NodeIdAlreadyBound(address currentOwner);
        /// The address moved its registration away and can never register
        /// again.
        error AddressMigrated(address operator);
    }

    /// `FeeRouter`: the governance-canonical served-bytes counter (ADR 036),
    /// the direct deposit that pays the fee recipient and credits the
    /// caller's vote weight, and the governed setters the fixture and the
    /// governance journeys send.
    #[sol(rpc)]
    contract FeeRouter {
        function bytesPerEpoch(address operator, uint64 epoch) external view returns (uint256);
        function feeRecipient() external view returns (address);
        function deliveryFloor() external view returns (uint256);
        function deposit(uint256 servedBytes, uint256 amount) external;
        function isKnownPool(address adapter, uint32 sourceDomain, address pool) external view returns (bool);
        function setKnownPool(address adapter, uint32 sourceDomain, address pool, bool known) external;
        function setFeeRecipient(address newAddr) external;
        function setDeliveryFloor(uint256 newFloor) external;
        /// One deposit landed: `amount` went to the fee recipient and
        /// `credit` bytes were added to `bytesPerEpoch[operator][epoch]`.
        event Deposited(
            address indexed depositor,
            address indexed operator,
            uint256 amount,
            uint256 servedBytes,
            uint256 credit,
            uint64 indexed epoch
        );
    }

    /// `DecdnGovernor`: the served-bytes-weighted Governor that proposes
    /// through the Timelock (ADR 036, ADR 009 § Sensitive proposals).
    #[sol(rpc)]
    contract DecdnGovernor {
        function propose(
            address[] targets,
            uint256[] values,
            bytes[] calldatas,
            string description
        ) external returns (uint256);
        function hashProposal(
            address[] targets,
            uint256[] values,
            bytes[] calldatas,
            bytes32 descriptionHash
        ) external pure returns (uint256);
        function queue(
            address[] targets,
            uint256[] values,
            bytes[] calldatas,
            bytes32 descriptionHash
        ) external returns (uint256);
        function execute(
            address[] targets,
            uint256[] values,
            bytes[] calldatas,
            bytes32 descriptionHash
        ) external payable returns (uint256);
        function castVote(uint256 proposalId, uint8 support) external returns (uint256);
        // `ProposalState`: Pending 0, Active 1, Canceled 2, Defeated 3,
        // Succeeded 4, Queued 5, Expired 6, Executed 7.
        function state(uint256 proposalId) external view returns (uint8);
        function proposalSnapshot(uint256 proposalId) external view returns (uint256);
        function proposalDeadline(uint256 proposalId) external view returns (uint256);
        function proposalEta(uint256 proposalId) external view returns (uint256);
        function isSensitive(uint256 proposalId) external view returns (bool);
        function getVotes(address account, uint256 timepoint) external view returns (uint256);
        function votingDelay() external view returns (uint256);
        function votingPeriod() external view returns (uint256);
        function SENSITIVE_DELAY() external view returns (uint256);
    }

    /// The OpenZeppelin `TimelockController` every proposal executes through.
    #[sol(rpc)]
    contract Timelock {
        function getMinDelay() external view returns (uint256);
        /// The operation is not in the state the call needs: an `execute`
        /// before the delay ran out.
        error TimelockUnexpectedOperationState(bytes32 operationId, bytes32 expectedStates);
    }

    /// `PublisherRegistry` namespace control plane (ADR 002) — the write
    /// surface the origin-publisher journeys (#1038/#1039) drive.
    #[sol(rpc)]
    contract PublisherRegistry {
        function createNamespace() external returns (uint256 namespaceId);
        function ownerOf(uint256 namespaceId) external view returns (address);
    }

    /// `OriginAssignment` origin seating (publisher) + reads (ADR 011). Whether a
    /// publisher wallet may seat origins is decided by a swappable
    /// `IVettingPolicy` (see [`ManualVettingPolicy`], the genesis default);
    /// `vettingPolicy` is the installed address and `setVettingPolicy` re-points
    /// it under `GOVERNANCE_ROLE`. A vetted publisher seats and unseats origins
    /// itself with no wait.
    #[sol(rpc)]
    contract OriginAssignment {
        // The installed vetting policy, and the governance setter that swaps it.
        function vettingPolicy() external view returns (address);
        function setVettingPolicy(address newPolicy) external;
        // Passthrough to `vettingPolicy().isVetted(publisher)`.
        function isVettedPublisher(address publisher) external view returns (bool);
        // A vetted namespace owner seats one origin. Instant: `getOrigins`
        // reflects it in the same transaction.
        function addOrigin(uint256 namespaceId, address operator) external;
        // Publisher (own namespace) or governance unseats one origin operator.
        function removeOrigin(uint256 namespaceId, address operator) external;
        function getOrigins(uint256 namespaceId) external view returns (address[] memory);
        function isAuthorizedOrigin(uint256 namespaceId, address operator) external view returns (bool);
    }

    /// `ManualVettingPolicy` — the genesis vetting policy (ADR 011). A
    /// `VETTER_ROLE` holder approves publishers via `setVetted`; `GOVERNANCE_ROLE`
    /// admins `VETTER_ROLE` (the Timelock post-handoff). The `ChainFixture` vets a
    /// publisher by impersonating the Timelock to grant itself `VETTER_ROLE` and
    /// then calling `setVetted`. [`ChainFixture::sign_vetting`] signs the
    /// `Vetting` approval a publisher submits with `claimVetting` instead.
    ///
    /// [`ChainFixture::sign_vetting`]: crate::chain::ChainFixture::sign_vetting
    #[sol(rpc)]
    contract ManualVettingPolicy {
        function VETTER_ROLE() external view returns (bytes32);
        function grantRole(bytes32 role, address account) external;
        function setVetted(address publisher, bool vetted) external;
        function isVetted(address publisher) external view returns (bool);
        function nonces(address publisher) external view returns (uint256);
    }

    /// The EIP-712 approval `ManualVettingPolicy.claimVetting` accepts.
    struct Vetting {
        address publisher;
        uint256 nonce;
    }


    /// `PaymentPool` construction parameters, read back so a redeployed pool
    /// copies the snapshot pool's economics and wiring (see
    /// `ChainFixture::redeploy_payment_pool`).
    #[sol(rpc)]
    contract PaymentPoolParams {
        function usdc() external view returns (address);
        function tokenMessenger() external view returns (address);
        function sweepRecipient() external view returns (address);
        function sweepDomain() external view returns (uint32);
        function disputeWindow() external view returns (uint32);
        function operatorBps() external view returns (uint256);
        function minDeposit() external view returns (uint64);
        function pauser() external view returns (address);
    }
}
