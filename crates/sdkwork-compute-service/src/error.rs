use std::error::Error;

use thiserror::Error;

/// Storage failures returned by a compute repository implementation.
#[derive(Debug, Error)]
pub enum ComputeRepositoryError {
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
