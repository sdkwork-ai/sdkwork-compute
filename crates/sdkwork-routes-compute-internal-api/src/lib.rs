//! Compute internal API route mount and operation inventory.

use axum::Router;
use sdkwork_compute_service::http::{build_authenticated_routes, AuthenticatedComputeHttpState};
use sdkwork_web_core::{HttpMethod, HttpRoute, HttpRouteManifest};

const ROUTES: &[HttpRoute] = &[
    HttpRoute::ingress_token(
        HttpMethod::Post,
        "/internal/v3/api/compute/provision",
        "compute",
        "compute.provision",
    )
    .with_required_permission("compute.provision")
    .with_idempotent(true),
    HttpRoute::ingress_token(
        HttpMethod::Get,
        "/internal/v3/api/compute/runtime-operations/{operationId}",
        "compute",
        "compute.runtimeOperations.retrieve",
    )
    .with_required_permission("compute.runtime.read"),
    HttpRoute::ingress_token(
        HttpMethod::Get,
        "/internal/v3/api/compute/runtime-tasks/{taskId}/operations/{operationId}",
        "compute",
        "compute.runtimeTasks.authorizeOperation",
    )
    .with_required_permission("compute.runtime.authorize"),
    HttpRoute::ingress_token(
        HttpMethod::Post,
        "/internal/v3/api/compute/runtime-tasks/{taskId}/operations/{operationId}/authorize-workload",
        "compute",
        "compute.runtimeTasks.authorizeWorkload",
    )
    .with_required_permission("compute.workload.authorize"),
];

/// Business router mounted by the Compute API assembly.
pub fn gateway_mount_business(state: AuthenticatedComputeHttpState) -> Router {
    build_authenticated_routes(state)
}

/// Single-surface router for route tests and standalone mounts.
pub fn gateway_mount(state: AuthenticatedComputeHttpState) -> Router {
    gateway_mount_business(state)
}

/// Complete route manifest consumed by API composition and Web Framework auth.
pub fn gateway_route_manifest() -> HttpRouteManifest {
    HttpRouteManifest::new(ROUTES)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn route_manifest_requires_internal_ingress_credentials() {
        let manifest = gateway_route_manifest();
        assert_eq!(manifest.routes().len(), 4);
        assert!(manifest
            .routes()
            .iter()
            .all(|route| route.auth.is_ingress_token_credential_mode()));
        assert!(manifest
            .routes()
            .iter()
            .any(|route| {
                route.method == HttpMethod::Post
                    && route.path
                        == "/internal/v3/api/compute/runtime-tasks/{taskId}/operations/{operationId}/authorize-workload"
                    && route.required_permission == Some("compute.workload.authorize")
            }));
    }
}
