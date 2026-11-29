//! Compute persistence, identity, and database lifecycle composition.
//!
//! This crate creates the production service graph without owning HTTP routes
//! or a listener. The API assembly and workers consume the returned service.

mod vm_runtime_worker;

pub use vm_runtime_worker::{TenantVmCredentials, VmHttpRuntimeOperationProvider};

use sdkwork_compute_repository_sqlx::port::PgComputeRepository;
use sdkwork_compute_service::{
    ComputeRepository, ComputeService, RuntimeOperationProvider, RuntimeOperationWorker,
};
use sdkwork_database_drift::DriftEngine;
use sdkwork_database_id::{NodeAllocatorConfig, NodeLease, SnowflakeNodeAllocator};
use sdkwork_database_lifecycle::{lifecycle_options_from_env, LifecycleOrchestrator};
use sdkwork_database_spi::{DatabaseAssetProvider, DatabaseManifest, DefaultDatabaseModule};
use sdkwork_database_sqlx::{create_process_shared_pool_from_env, DatabasePool};
use sdkwork_iam_web_adapter::iam_web_request_context_resolver_from_env_for_audiences;
use sqlx::{postgres::PgPoolOptions, PgPool};
use std::path::PathBuf;
use std::sync::Arc;

/// Production Compute graph backed by PostgreSQL and a leased Snowflake node.
pub struct ComputeServiceHost {
    pub service: Arc<ComputeService>,
    pub repository: Arc<dyn ComputeRepository>,
    pub repository_pool: Arc<PgPool>,
    pub database_pool: DatabasePool,
    pub id_lease: NodeLease,
}

/// Connects to the process-shared SDKWORK database, applies configured
/// lifecycle policy, and rejects schema drift before exposing the service.
pub async fn bootstrap_compute_service_host_from_env() -> Result<ComputeServiceHost, String> {
    let _ = dotenvy::dotenv();
    let database_pool = connect_database_pool_from_env().await?;
    if database_pool.as_postgres().is_none() {
        return Err("Compute requires an authoritative PostgreSQL database".to_owned());
    }
    ensure_database_lifecycle(database_pool.clone(), false).await?;
    let repository_pool = connect_compute_repository_pool(&database_pool.config().url).await?;
    bootstrap_with_pools(database_pool, repository_pool).await
}

/// Builds the Compute service graph with a caller-owned repository pool.
pub async fn bootstrap_compute_service_host_with_pool(
    repository_pool: PgPool,
) -> Result<ComputeServiceHost, String> {
    let _ = dotenvy::dotenv();
    let database_pool = connect_database_pool_from_env().await?;
    if database_pool.as_postgres().is_none() {
        return Err("Compute requires an authoritative PostgreSQL database".to_owned());
    }
    ensure_database_lifecycle(database_pool.clone(), false).await?;
    bootstrap_with_pools(database_pool, repository_pool).await
}

async fn bootstrap_with_pools(
    database_pool: DatabasePool,
    repository_pool: PgPool,
) -> Result<ComputeServiceHost, String> {
    let (id_generator, id_lease) = allocate_compute_id_generator(&database_pool).await?;
    let repository = Arc::new(PgComputeRepository::with_id_generator(
        Arc::new(repository_pool.clone()),
        Arc::new(id_generator),
    ));
    let worker_repository = Arc::clone(&repository) as Arc<dyn ComputeRepository>;
    Ok(ComputeServiceHost {
        service: Arc::new(ComputeService::new(repository)),
        repository: worker_repository,
        repository_pool: Arc::new(repository_pool),
        database_pool,
        id_lease,
    })
}

/// Composes the Compute-owned worker with the authenticated VM runtime API.
pub async fn build_vm_runtime_worker(
    host: &ComputeServiceHost,
) -> Result<RuntimeOperationWorker, String> {
    let worker_id = std::env::var("SDKWORK_COMPUTE_RUNTIME_WORKER_ID")
        .map_err(|_| "SDKWORK_COMPUTE_RUNTIME_WORKER_ID is required".to_owned())?;
    let vm_provider = VmHttpRuntimeOperationProvider::from_env()?;
    let iam_resolver = iam_web_request_context_resolver_from_env_for_audiences(&["sdkwork-vm"])
        .await
        .map_err(|_| "VM service IAM credential authority is unavailable".to_owned())?;
    vm_provider.validate_iam_credentials(&iam_resolver).await?;
    let vm_provider: Arc<dyn RuntimeOperationProvider> = Arc::new(vm_provider);
    RuntimeOperationWorker::new(
        worker_id,
        Arc::clone(&host.repository),
        [("*".to_owned(), vm_provider)],
    )
    .map_err(|_| "Compute VM runtime worker configuration is invalid".to_owned())
}

/// Converges Compute database schema using the canonical database SPI.
///
/// The explicit migration command passes `force_migrate = true`. Serving uses
/// the database manifest and environment settings, then checks drift closed.
pub async fn ensure_database_lifecycle(
    database_pool: DatabasePool,
    force_migrate: bool,
) -> Result<(), String> {
    let module = database_module()?;
    let manifest = DatabaseManifest::from_file(module.manifest_path())
        .map_err(|error| format!("read Compute database manifest failed: {error}"))?;
    let options = lifecycle_options_from_env("COMPUTE", &manifest);
    let orchestrator = LifecycleOrchestrator::new(database_pool.clone(), module.clone())
        .with_applied_by("sdkwork-compute");
    orchestrator
        .init()
        .await
        .map_err(|error| format!("Compute database lifecycle init failed: {error}"))?;
    if force_migrate || options.auto_migrate {
        orchestrator
            .migrate()
            .await
            .map_err(|error| format!("Compute database migration failed: {error}"))?;
    }
    let drift = DriftEngine::new(database_pool, module)
        .analyze()
        .await
        .map_err(|error| format!("Compute database drift check failed: {error}"))?;
    if drift.summary.error > 0 {
        let details = drift
            .diffs
            .iter()
            .filter(|diff| diff.severity == "error")
            .take(5)
            .map(|diff| diff.message.as_str())
            .collect::<Vec<_>>()
            .join("; ");
        return Err(format!(
            "Compute database schema drift detected ({} error(s)): {details}. Run `pnpm db:migrate` and then `pnpm db:drift:check`",
            drift.summary.error
        ));
    }
    Ok(())
}

/// Runs the standard explicit migration lifecycle and drift check.
pub async fn migrate_database_from_env() -> Result<(), String> {
    let _ = dotenvy::dotenv();
    let database_pool = connect_database_pool_from_env().await?;
    ensure_database_lifecycle(database_pool, true).await
}

async fn connect_database_pool_from_env() -> Result<DatabasePool, String> {
    create_process_shared_pool_from_env("COMPUTE")
        .await
        .map_err(|error| format!("read Compute database configuration failed: {error}"))?
        .ok_or_else(|| "SDKWORK_DATABASE_* configuration for Compute is required".to_owned())
}

async fn connect_compute_repository_pool(url: &str) -> Result<PgPool, String> {
    PgPoolOptions::new()
        .max_connections(32)
        .connect(url)
        .await
        .map_err(|error| format!("Compute PostgreSQL connection failed: {error}"))
}

async fn allocate_compute_id_generator(
    database_pool: &DatabasePool,
) -> Result<(sdkwork_database_id::SnowflakeIdGenerator, NodeLease), String> {
    SnowflakeNodeAllocator::allocate_process_generator(
        database_pool,
        &NodeAllocatorConfig::from_service_name("sdkwork-compute"),
    )
    .await
    .map_err(|error| format!("allocate Compute Snowflake node lease failed: {error}"))
}

fn database_module() -> Result<Arc<DefaultDatabaseModule>, String> {
    let app_root = std::env::var("SDKWORK_COMPUTE_APP_ROOT")
        .map(PathBuf::from)
        .unwrap_or_else(|_| {
            PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                .join("../..")
                .canonicalize()
                .unwrap_or_else(|_| PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../.."))
        });
    Ok(Arc::new(
        DefaultDatabaseModule::from_app_root(&app_root)
            .map_err(|error| format!("load Compute database module failed: {error}"))?,
    ))
}

#[cfg(test)]
mod tests {
    #[test]
    fn service_host_has_no_http_listener_dependency() {
        let manifest = include_str!("../Cargo.toml");
        let runtime_dependencies = manifest
            .split("[dev-dependencies]")
            .next()
            .unwrap_or(manifest);
        assert!(!runtime_dependencies
            .lines()
            .any(|line| line.starts_with("axum ")));
        assert!(!runtime_dependencies.contains("sdkwork-web-bootstrap"));
    }
}
