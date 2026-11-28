//! Durable Compute-owned runtime operation task contracts.

use serde::{Deserialize, Serialize};

use crate::runtime_provider::{
    RuntimeOperationObservation, RuntimeOperationRequest, RuntimeProviderError,
};

/// Persisted state of one Compute runtime operation.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RuntimeOperationTaskState {
    /// Accepted and ready for a worker to claim.
    Queued,
    /// Claimed by one worker under a finite lease.
    Running,
    /// Provider returned a correlated observation that Compute committed.
    Succeeded,
    /// Provider returned a definitive failure before an unknown outcome.
    Failed,
    /// The provider may have applied the operation and requires reconciliation.
    OutcomeUnknown,
}

/// Compute-owned durable task evidence for one runtime operation.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RuntimeOperationTask {
    /// Tenant that owns the Compute operation.
    pub tenant_id: String,
    /// Stable Compute task identifier carried by the request.
    pub task_id: String,
    /// Stable operation identity and repository idempotency key.
    pub operation_id: String,
    /// Immutable operation request accepted from the authorized Compute boundary.
    pub request: RuntimeOperationRequest,
    /// Current durable task state.
    pub state: RuntimeOperationTaskState,
    /// Provider observation committed by the active worker lease.
    pub observation: Option<RuntimeOperationObservation>,
    /// Sanitized provider failure when the operation did not complete.
    pub failure: Option<RuntimeProviderError>,
    /// Internal worker lease generation, independent of allocation fencing.
    pub lease_generation: i64,
    /// Number of worker claims. An expired operation is never automatically reclaimed.
    pub attempts: i32,
    /// Worker holding the active lease.
    pub worker_id: Option<String>,
    /// Active lease expiry as Unix milliseconds.
    pub lease_expires_at_unix_ms: Option<i64>,
}

/// Compare-and-set token for one claimed runtime operation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RuntimeOperationTaskClaim {
    /// Tenant scope bound to the task.
    pub tenant_id: String,
    /// Operation identity bound to the task.
    pub operation_id: String,
    /// Worker identity that acquired the lease.
    pub worker_id: String,
    /// Monotonic task lease generation.
    pub lease_generation: i64,
    /// Finite lease boundary as Unix milliseconds.
    pub lease_expires_at_unix_ms: i64,
    /// Immutable operation request to pass to the provider.
    pub request: RuntimeOperationRequest,
}

/// Result of one bounded runtime worker iteration.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RuntimeOperationWorkerResult {
    /// No queued task was available.
    Idle,
    /// Provider observation was committed.
    Succeeded,
    /// A definitive provider failure was committed.
    Failed,
    /// Provider outcome is uncertain and requires reconciliation.
    OutcomeUnknown,
    /// The worker lost its lease before it could commit a result.
    LeaseLost,
}
