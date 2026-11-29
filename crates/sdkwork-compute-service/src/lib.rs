//! Compute lease and on-demand allocation domain (REQ-2026-1004 / ADR-20261004).
//!
//! Owns compute nodes, rentable offerings/instances, and consumer
//! allocations. Consumers (agents, sandbox, webserver) hold only
//! allocation/instance references.

pub mod error;
pub mod http;
pub mod lifecycle_task;
pub mod model;
pub mod provisioning;
pub mod repository;
pub mod runtime_provider;
pub mod service;
pub mod worker;

pub use error::ComputeRepositoryError;
pub use lifecycle_task::{
    RuntimeOperationTask, RuntimeOperationTaskClaim, RuntimeOperationTaskState,
    RuntimeOperationWorkerResult, RuntimeWorkloadAuthorizationRequest,
};
pub use model::{
    ComputeAllocation, ComputeInstance, ComputeNode, ComputeOffering, ComputeResourceQuota,
};
pub use provisioning::{ComputeProvisionRequest, ComputeProvisionedResources};
pub use repository::{ComputeRepository, InMemoryComputeRepository};
pub use runtime_provider::{
    validate_runtime_operation_observation, RuntimeEndpoint, RuntimeInstanceSpec,
    RuntimeObservedState, RuntimeOperation, RuntimeOperationContext, RuntimeOperationKind,
    RuntimeOperationObservation, RuntimeOperationOutcome, RuntimeOperationProvider,
    RuntimeOperationRequest, RuntimeProviderError,
};
pub use service::ComputeService;
pub use worker::RuntimeOperationWorker;
