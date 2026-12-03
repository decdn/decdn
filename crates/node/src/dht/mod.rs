//! Kademlia content DHT (`cdn/dht/v1`) — runtime-side modules.
//!
//! See [ADR 022](https://github.com/decdn/decdn/blob/main/adr/022-content-discovery.md) for the canonical design.
//! Wire types live in [`decdn_protocol::dht`]; this module owns the routing
//! table, rate limiter, record store, republish scheduler, and the
//! requester-side iterative lookup that surround the handler.

pub mod attestation;
pub mod auth;
pub mod bootstrap;
pub mod bucket_refresh;
pub mod candidate_cache;
pub mod chain_origin_directory;
pub mod chain_participating_set;
pub(crate) mod chain_projection;
pub mod client;
pub mod dial_addrs;
pub mod lookup;
pub mod negative_cache;
pub mod node_address;
pub mod operator_registry;
pub mod origin;
pub mod participating_set;
pub mod publish;
pub mod rate_limit;
pub mod records;
pub mod routing;
pub mod seated_origins;

pub use attestation::AttestationVerifier;
pub use auth::AuthenticatedNodeId;
pub use bootstrap::{BootstrapOutcome, bootstrap};
pub use candidate_cache::{CachedCandidate, CandidateCache, DISCOVERY_ANSWER_TTL};
pub use chain_origin_directory::ChainOriginDirectory;
pub use chain_participating_set::ChainParticipatingSet;
pub use lookup::{Lookup, LookupConfig, find_providers};
pub use negative_cache::NegativeCandidateCache;
#[cfg(any(test, feature = "test-support"))]
pub use node_address::StaticNodeAddressDirectory;
pub use node_address::{ChainNodeAddressDirectory, NodeAddressResolver};
#[cfg(any(test, feature = "test-support"))]
pub use origin::StaticOriginDirectory;
pub use origin::{EmptyOriginDirectory, OriginDirectory};
#[cfg(any(test, feature = "test-support"))]
pub use participating_set::ConfigParticipatingSet;
pub use participating_set::ParticipatingSet;
pub use publish::RepublishScheduler;
pub use rate_limit::{DhtRateLimiter, DhtRejectLayer};
pub use records::{AttestedBy, InsertOutcome, RecordStore, RecordStoreConfig};
pub use routing::{NODE_ID_LEN, NodeId, RoutingTable, xor_distance};
pub use seated_origins::{SeatedOriginSet, SeatedOrigins};
