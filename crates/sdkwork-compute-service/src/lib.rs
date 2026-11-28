//! Compute lease and on-demand allocation domain (REQ-2026-1004 / ADR-20261004).
//!
//! Owns compute nodes, rentable offerings/instances, and consumer
//! allocations. Consumers (agents, sandbox, webserver) hold only
//! allocation/instance references.

pub mod error;
pub mod http;
pub mod model;
pub mod repository;
pub mod runtime_provider;
pub mod service;

pub use error::ComputeRepositoryError;
pub use model::{ComputeAllocation, ComputeInstance, ComputeNode, ComputeOffering};
pub use repository::{ComputeRepository, InMemoryComputeRepository};
pub use runtime_provider::{
    validate_runtime_operation_observation, RuntimeEndpoint, RuntimeInstanceSpec,
    RuntimeObservedState, RuntimeOperation, RuntimeOperationContext, RuntimeOperationKind,
    RuntimeOperationObservation, RuntimeOperationOutcome, RuntimeOperationProvider,
    RuntimeOperationRequest, RuntimeProviderError, MAX_RUNTIME_IDENTIFIER_LENGTH,
};
pub use service::ComputeService;
