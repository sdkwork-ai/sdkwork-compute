use std::error::Error;

use thiserror::Error;

/// Storage failures returned by a compute repository implementation.
#[derive(Debug, Error)]
pub enum ComputeRepositoryError {
    /// Runtime operation request is malformed or its identity conflicts with stored work.
    #[error("compute runtime operation request is invalid or conflicts with existing work")]
    InvalidRuntimeOperation,
    /// An operation identity or idempotency key was reused for different request content.
    #[error("compute runtime operation idempotency conflict")]
    IdempotencyConflict,
    /// No eligible node has enough reserved capacity for the request.
    #[error("compute capacity is unavailable")]
    NoCapacity,
    /// The requested reservation exceeds a configured tenant or project limit.
    #[error("compute resource quota is exceeded")]
    QuotaExceeded,
    /// A resource quota policy has an invalid scope or limit.
    #[error("compute resource quota is invalid")]
    InvalidResourceQuota,
    /// A tenant-scoped resource could not be resolved.
    #[error("compute resource was not found")]
    NotFound,
    /// A lifecycle action is not valid for the resource's current state.
    #[error("compute resource lifecycle transition is not allowed")]
    InvalidInstanceState,
    /// A tenant-scoped resource pool definition or selected pool is invalid.
    #[error("compute resource pool is invalid")]
    InvalidResourcePool,
    /// A tenant-scoped compute image definition is invalid.
    #[error("compute image is invalid")]
    InvalidImage,
    /// A catalog entry cannot satisfy the requested launch shape.
    #[error("compute catalog entry is not usable for this launch")]
    CatalogUnavailable,
    /// Existing Compute records cannot be reconciled with the request.
    #[error("compute provisioning conflicts with existing records")]
    ProvisioningConflict,
    /// A repository operation failed. The source is retained for diagnostics
    /// and must not be copied into a public API response.
    #[error("compute repository {operation} failed")]
    OperationFailed {
        operation: &'static str,
        #[source]
        source: Box<dyn Error + Send + Sync>,
    },
    /// A persisted value could not be decoded into the domain model.
    #[error("compute repository returned invalid stored data")]
    InvalidStoredData(#[source] Box<dyn Error + Send + Sync>),
}

impl ComputeRepositoryError {
    /// Wraps an implementation-specific failure with a safe operation label.
    pub fn operation_failed(
        operation: &'static str,
        source: impl Error + Send + Sync + 'static,
    ) -> Self {
        Self::OperationFailed {
            operation,
            source: Box::new(source),
        }
    }

    /// Wraps a decoding failure without exposing stored data in the message.
    pub fn invalid_stored_data(source: impl Error + Send + Sync + 'static) -> Self {
        Self::InvalidStoredData(Box::new(source))
    }
}
