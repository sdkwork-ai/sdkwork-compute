//! PostgreSQL sqlx repository for the compute lease domain.
//!
//! Implements CRUD for compute_node, compute_offering, compute_instance,
//! and compute_allocation tables per the baseline DDL.

pub mod allocation;
pub mod image;
pub mod instance;
pub mod node;
pub mod port;
pub mod provisioning;
pub mod quota;
pub mod resource_pool;
pub mod runtime_operation;

use sqlx::PgPool;

/// Errors from the compute PostgreSQL repository.
#[derive(Debug, thiserror::Error)]
pub enum ComputeRepositoryError {
    #[error("runtime operation idempotency conflict")]
    IdempotencyConflict,
    #[error("runtime operation request is invalid")]
    InvalidRuntimeOperation,
    #[error("runtime operation data is invalid")]
    InvalidRuntimeOperationData(String),
    #[error("runtime operation data could not be serialized")]
    SerializationFailure(String),
    #[error("runtime operation ID provider failed")]
    IdProviderFailure(String),
    #[error("compute node not found: {0}")]
    NodeNotFound(String),
    #[error("compute instance not found: {0}")]
    InstanceNotFound(String),
    #[error("compute allocation not found: {0}")]
    AllocationNotFound(String),
    #[error("optimistic version conflict on {0}")]
    VersionConflict(String),
    #[error("database error: {0}")]
    Database(#[from] sqlx::Error),
}

pub type RepoResult<T> = Result<T, ComputeRepositoryError>;

/// PostgreSQL connection pool wrapper for compute repositories.
#[derive(Clone)]
pub struct ComputePool {
    pool: PgPool,
}

impl ComputePool {
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    pub fn pool(&self) -> &PgPool {
        &self.pool
    }
}
