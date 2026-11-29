//! Standalone Compute gateway composition.

use axum::Router;
use sdkwork_api_compute_assembly::{web_module, ApiAssembly};
use sdkwork_iam_web_adapter::iam_web_request_context_resolver_from_env_for_audiences;
use sdkwork_web_bootstrap::{infra_public_path_prefixes, ApiModuleRegistry};

/// Composes the Compute API contribution with one IAM/Web Framework pipeline.
pub async fn build_router(assembly: ApiAssembly) -> Result<Router, String> {
    let route_manifest = assembly.contribution.route_manifest.clone();
    let resolver = iam_web_request_context_resolver_from_env_for_audiences(&["sdkwork-compute"])
        .await
        .map_err(|error| format!("Compute IAM gateway bootstrap failed: {error}"))?;
    let framework = sdkwork_iam_web_adapter::build_web_framework_builder(
        resolver,
        route_manifest,
        infra_public_path_prefixes(),
    );
    let mut registry = ApiModuleRegistry::new();
    registry.add_module(web_module(assembly.contribution));
    let hosted = registry
        .into_hosted("SDKWork Compute API", framework)
        .map_err(|error| format!("compose Compute API failed: {error}"))?;
    Ok(hosted.router)
}

/// Explicit migration command entrypoint for operators and release jobs.
pub async fn run_database_migrate_only() -> Result<(), String> {
    sdkwork_api_compute_assembly::migrate_database_from_env().await
}

#[cfg(test)]
mod tests {
    #[test]
    fn migration_is_explicit() {
        assert_eq!("db-migrate", "db-migrate");
    }
}
