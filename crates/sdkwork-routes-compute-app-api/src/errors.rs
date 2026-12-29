//! Typed API errors for the Compute app-api surface.

use axum::http::StatusCode;
use sdkwork_compute_service::ComputeRepositoryError;

/// One API failure already reduced to the wire status and a client-safe message.
#[derive(Debug)]
pub struct ComputeAppApiError {
    status: StatusCode,
    message: String,
}

impl ComputeAppApiError {
    #[must_use]
    pub fn new(status: StatusCode, message: impl Into<String>) -> Self {
        Self {
            status,
            message: message.into(),
        }
    }

    #[must_use]
    pub fn bad_request(message: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, message)
    }

    #[must_use]
    pub fn not_found(message: impl Into<String>) -> Self {
        Self::new(StatusCode::NOT_FOUND, message)
    }

    #[must_use]
    pub fn conflict(message: impl Into<String>) -> Self {
        Self::new(StatusCode::CONFLICT, message)
    }

    #[must_use]
    pub fn unavailable(message: impl Into<String>) -> Self {
        Self::new(StatusCode::SERVICE_UNAVAILABLE, message)
    }

    #[must_use]
    pub fn internal(message: impl Into<String>) -> Self {
        Self::new(StatusCode::INTERNAL_SERVER_ERROR, message)
    }

    /// A malformed instance identifier can never name a row, so it is reported
    /// as absent rather than as a format oracle.
    #[must_use]
    pub fn instance_not_found() -> Self {
        Self::not_found("compute instance does not exist")
    }

    #[must_use]
    pub fn status(&self) -> StatusCode {
        self.status
    }

    #[must_use]
    pub fn message(&self) -> &str {
        &self.message
    }
}

impl From<ComputeRepositoryError> for ComputeAppApiError {
    fn from(error: ComputeRepositoryError) -> Self {
        match error {
            ComputeRepositoryError::NotFound => Self::instance_not_found(),
            ComputeRepositoryError::InvalidRuntimeOperation => {
                Self::bad_request("the compute request is invalid")
            }
            ComputeRepositoryError::InvalidResourceQuota
            | ComputeRepositoryError::InvalidResourcePool
            | ComputeRepositoryError::InvalidImage => {
                Self::bad_request("the compute resource definition is invalid")
            }
            ComputeRepositoryError::InvalidInstanceState => {
                Self::conflict("the requested lifecycle transition is not allowed")
            }
            ComputeRepositoryError::CatalogUnavailable => {
                Self::conflict("the selected instance type or image cannot satisfy this launch")
            }
            ComputeRepositoryError::NoCapacity => {
                Self::conflict("compute capacity is unavailable")
            }
            ComputeRepositoryError::QuotaExceeded => {
                Self::conflict("configured compute resource quota is exceeded")
            }
            ComputeRepositoryError::IdempotencyConflict => {
                Self::conflict("the idempotency key was already used for a different request")
            }
            ComputeRepositoryError::ProvisioningConflict => {
                Self::conflict("the compute request conflicts with existing records")
            }
            ComputeRepositoryError::OperationFailed { .. }
            | ComputeRepositoryError::InvalidStoredData(_) => {
                Self::internal("compute state is temporarily unavailable")
            }
        }
    }
}
