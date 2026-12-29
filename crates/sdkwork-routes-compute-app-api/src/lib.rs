#![forbid(unsafe_code)]
//! SDKWork Compute app-api cloud resource surface (`API_SPEC.md`).
//!
//! The browser/console-facing half of the compute domain: a signed-in
//! principal lists, launches, reads, and drives lifecycle commands on the
//! instances it owns, and reads the tenant instance type, image, and resource
//! pool catalog. Every business route is IAM dual-token gated, and tenant and
//! owner scope are derived server-side from the verified principal.

use std::sync::Arc;

use axum::{
    routing::{get, post},
    Router,
};
use sdkwork_compute_service::ComputeService;
use sdkwork_web_core::HttpRouteManifest;

mod errors;
mod handlers;
mod http_route_manifest;
mod paths;
mod payloads;
mod ports;
mod response;

pub use errors::ComputeAppApiError;
pub use handlers::{
    create_instance, list_images, list_instance_types, list_instances, list_resource_pools,
    reboot_instance, retrieve_image, retrieve_instance, retrieve_instance_type,
    retrieve_resource_pool, retrieve_runtime_operation, start_instance, stop_instance,
    terminate_instance,
};
pub use http_route_manifest::{
    PERM_CATALOG_READ, PERM_INSTANCES_CREATE, PERM_INSTANCES_READ, PERM_INSTANCES_REBOOT,
    PERM_INSTANCES_START, PERM_INSTANCES_STOP, PERM_INSTANCES_TERMINATE, PERM_RUNTIME_READ,
};
pub use paths::{
    IMAGE, IMAGES, INSTANCE, INSTANCES, INSTANCE_REBOOT, INSTANCE_START, INSTANCE_STOP,
    INSTANCE_TERMINATE, INSTANCE_TYPE, INSTANCE_TYPES, RESOURCE_POOL, RESOURCE_POOLS,
    RUNTIME_OPERATION,
};
pub use payloads::{
    CatalogListQuery, ComputeAllocationView, ComputeImageView, ComputeInstanceView,
    ComputeOfferingView, ComputeResourcePoolView, ComputeRuntimeTaskView, InstanceLifecycleBody,
    InstanceLifecycleResultView, InstanceListQuery, RunInstanceBody, RunInstanceResultView,
    ValidatedOffsetPage,
};
pub use ports::ComputeAppRequestContext;
pub use response::{
    finish_api_created, finish_api_json, item_data, offset_page_data, ApiResult,
};

/// Shared state for every Compute app-api handler.
#[derive(Clone)]
pub struct AppState {
    /// Compute domain service shared with the internal surface.
    pub service: Arc<ComputeService>,
}

pub(crate) fn business_routes() -> Router<AppState> {
    Router::new()
        .route(
            paths::INSTANCES,
            get(list_instances).post(create_instance),
        )
        .route(paths::INSTANCE, get(retrieve_instance))
        .route(paths::INSTANCE_START, post(start_instance))
        .route(paths::INSTANCE_STOP, post(stop_instance))
        .route(paths::INSTANCE_REBOOT, post(reboot_instance))
        .route(paths::INSTANCE_TERMINATE, post(terminate_instance))
        .route(paths::INSTANCE_TYPES, get(list_instance_types))
        .route(paths::INSTANCE_TYPE, get(retrieve_instance_type))
        .route(paths::IMAGES, get(list_images))
        .route(paths::IMAGE, get(retrieve_image))
        .route(paths::RESOURCE_POOLS, get(list_resource_pools))
        .route(paths::RESOURCE_POOL, get(retrieve_resource_pool))
        .route(paths::RUNTIME_OPERATION, get(retrieve_runtime_operation))
}

/// The business routes of this surface, for the composing assembly only.
#[must_use]
pub fn assembly_business_router(state: AppState) -> Router {
    business_routes().with_state(state)
}

/// The route manifest this surface publishes to the composing assembly.
#[must_use]
pub fn app_route_manifest() -> HttpRouteManifest {
    http_route_manifest::app_route_manifest()
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{
        body::Body,
        http::{Request, StatusCode},
    };
    use http_body_util::BodyExt;
    use sdkwork_compute_service::InMemoryComputeRepository;
    use sdkwork_web_core::{
        ServerRequestId, WebApiSurface, WebAuthLevel, WebAuthMode, WebRequestContext,
        WebRequestPrincipal, WebSubjectType, WebTransportFacts,
    };
    use tower::ServiceExt;

    fn test_state() -> AppState {
        AppState {
            service: Arc::new(ComputeService::new(Arc::new(
                InMemoryComputeRepository::new(),
            ))),
        }
    }

    fn context(tenant_id: &str, subject_id: &str) -> WebRequestContext {
        let principal = WebRequestPrincipal::builder()
            .tenant_id(tenant_id)
            .user_id(subject_id)
            .app_id("sdkwork-compute")
            .auth_level(WebAuthLevel::Password)
            .subject_type(WebSubjectType::User)
            .build();
        WebRequestContext {
            request_id: ServerRequestId("550e8400-e29b-41d4-a716-446655440000".to_owned()),
            api_surface: WebApiSurface::AppApi,
            auth_mode: WebAuthMode::DualToken,
            transport: WebTransportFacts {
                path: paths::INSTANCES.to_owned(),
                method: "GET".to_owned(),
                auth_token_present: true,
                access_token_present: true,
                api_key_present: false,
                ingress_token_present: false,
                oauth_bearer_present: false,
                agent_token_present: false,
            },
            principal: Some(principal),
            locale: None,
            client_kind: None,
            operation: None,
            trace_id: None,
            idempotency_key: None,
        }
    }

    fn request(
        method: &str,
        uri: &str,
        scope: &ComputeAppRequestContext,
        body: Option<serde_json::Value>,
        idempotency_key: Option<&str>,
    ) -> Request<Body> {
        let mut builder = Request::builder().method(method).uri(uri);
        if body.is_some() {
            builder = builder.header("content-type", "application/json");
        }
        if let Some(key) = idempotency_key {
            builder = builder.header("idempotency-key", key);
        }
        let mut req = builder
            .body(match body {
                Some(value) => Body::from(value.to_string()),
                None => Body::empty(),
            })
            .expect("request builds");
        req.extensions_mut()
            .insert(context(&scope.tenant_id, &scope.subject_id));
        req.extensions_mut().insert(scope.clone());
        req
    }

    async fn seed_catalog(state: &AppState) {
        let service = &state.service;
        service
            .register_offering(sdkwork_compute_service::ComputeOffering {
                tenant_id: "10".to_owned(),
                offering_id: "type-small".to_owned(),
                display_name: Some("Small".to_owned()),
                vcpu: 1,
                memory_mb: 512,
                disk_mb: 1024,
                assurance_level: "container".to_owned(),
                unit_basis: "per_hour".to_owned(),
                family: "standard".to_owned(),
                architecture: "x86_64".to_owned(),
                virtualization_type: "container".to_owned(),
                provider_type: "docker".to_owned(),
                node_kind: "docker".to_owned(),
                gpu_count: 0,
                gpu_type: None,
                network_performance: Some("low".to_owned()),
                elastic_scaling_supported: false,
                serverless_supported: false,
                status: "active".to_owned(),
                version: 1,
                created_at: "2026-12-29T00:00:00Z".to_owned(),
                updated_at: "2026-12-29T00:00:00Z".to_owned(),
                deleted_at: None,
            })
            .await
            .expect("offering registers");
        service
            .register_image(sdkwork_compute_service::ComputeImage {
                tenant_id: "10".to_owned(),
                image_id: "img-app".to_owned(),
                display_name: Some("App".to_owned()),
                image_reference: format!("registry.example/app@sha256:{}", "a".repeat(64)),
                provider_type: "docker".to_owned(),
                architecture: "x86_64".to_owned(),
                os_type: "linux".to_owned(),
                description: None,
                status: "active".to_owned(),
                metadata: serde_json::json!({}),
                version: 1,
                created_at: "2026-12-29T00:00:00Z".to_owned(),
                updated_at: "2026-12-29T00:00:00Z".to_owned(),
                deleted_at: None,
            })
            .await
            .expect("image registers");
        service
            .register_node(sdkwork_compute_service::ComputeNode {
                tenant_id: "10".to_owned(),
                node_id: "node-1".to_owned(),
                display_name: None,
                node_kind: "docker".to_owned(),
                dispatch_endpoint: "unix:///run/docker.sock".to_owned(),
                region: Some("local".to_owned()),
                availability_zone: None,
                architecture: "x86_64".to_owned(),
                pool_id: None,
                gpu_count: 0,
                gpu_type: None,
                assurance_capabilities: vec!["container".to_owned()],
                capacity_vcpu: 8,
                capacity_memory_mb: 8192,
                capacity_disk_mb: 100_000,
                max_units: 4,
                status: "active".to_owned(),
                last_heartbeat_at: None,
                health_state: None,
                metadata: serde_json::json!({}),
                version: 1,
                created_at: "2026-12-29T00:00:00Z".to_owned(),
                updated_at: "2026-12-29T00:00:00Z".to_owned(),
                deleted_at: None,
            })
            .await
            .expect("node registers");
    }

    #[tokio::test]
    async fn list_instances_fails_closed_without_verified_context() {
        let app = assembly_business_router(test_state());
        let req = Request::builder()
            .method("GET")
            .uri(paths::INSTANCES)
            .body(Body::empty())
            .unwrap();
        let response = app.oneshot(req).await.unwrap();
        assert_ne!(response.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn run_instance_requires_idempotency_key_and_catalog() {
        let state = test_state();
        seed_catalog(&state).await;
        let app = assembly_business_router(state);
        let scope = ComputeAppRequestContext {
            tenant_id: "10".to_owned(),
            subject_id: "user-1".to_owned(),
            project_id: None,
        };
        let body = serde_json::json!({
            "instanceTypeId": "type-small",
            "imageId": "img-app"
        });

        let missing_key = app
            .clone()
            .oneshot(request(
                "POST",
                paths::INSTANCES,
                &scope,
                Some(body.clone()),
                None,
            ))
            .await
            .unwrap();
        assert_eq!(missing_key.status(), StatusCode::BAD_REQUEST);

        let created = app
            .clone()
            .oneshot(request(
                "POST",
                paths::INSTANCES,
                &scope,
                Some(body),
                Some("launch-1"),
            ))
            .await
            .unwrap();
        assert_eq!(created.status(), StatusCode::CREATED);
        let created = created.into_body().collect().await.unwrap().to_bytes();
        let created: serde_json::Value = serde_json::from_slice(&created).unwrap();
        assert_eq!(created["code"], 0);
        assert_eq!(created["data"]["item"]["instance"]["state"], "pending");
        assert_eq!(
            created["data"]["item"]["instance"]["memoryMb"],
            "512",
            "int64 wire values are decimal strings"
        );
        assert_eq!(
            created["data"]["item"]["runtimeTask"]["operation"],
            "create"
        );
        let instance_id = created["data"]["item"]["instance"]["instanceId"]
            .as_str()
            .unwrap()
            .to_owned();

        let replay = app
            .clone()
            .oneshot(request(
                "POST",
                paths::INSTANCES,
                &scope,
                Some(serde_json::json!({
                    "instanceTypeId": "type-small",
                    "imageId": "img-app"
                })),
                Some("launch-1"),
            ))
            .await
            .unwrap();
        assert_eq!(replay.status(), StatusCode::CREATED);
        let replay = replay.into_body().collect().await.unwrap().to_bytes();
        let replay: serde_json::Value = serde_json::from_slice(&replay).unwrap();
        assert_eq!(
            replay["data"]["item"]["instance"]["instanceId"],
            instance_id
        );

        let other_owner = ComputeAppRequestContext {
            tenant_id: "10".to_owned(),
            subject_id: "user-2".to_owned(),
            project_id: None,
        };
        let hidden = app
            .clone()
            .oneshot(request(
                "GET",
                &format!("/app/v3/api/compute/instances/{instance_id}"),
                &other_owner,
                None,
                None,
            ))
            .await
            .unwrap();
        assert_eq!(hidden.status(), StatusCode::NOT_FOUND);

        let listed = app
            .clone()
            .oneshot(request("GET", paths::INSTANCES, &scope, None, None))
            .await
            .unwrap();
        assert_eq!(listed.status(), StatusCode::OK);
        let listed = listed.into_body().collect().await.unwrap().to_bytes();
        let listed: serde_json::Value = serde_json::from_slice(&listed).unwrap();
        assert_eq!(listed["data"]["items"].as_array().unwrap().len(), 1);
        assert_eq!(listed["data"]["pageInfo"]["totalItems"], "1");

        let catalog = app
            .clone()
            .oneshot(request("GET", paths::INSTANCE_TYPES, &scope, None, None))
            .await
            .unwrap();
        assert_eq!(catalog.status(), StatusCode::OK);
        let catalog = catalog.into_body().collect().await.unwrap().to_bytes();
        let catalog: serde_json::Value = serde_json::from_slice(&catalog).unwrap();
        assert_eq!(
            catalog["data"]["items"][0]["instanceTypeId"],
            "type-small"
        );
        assert_eq!(catalog["data"]["items"][0]["memoryMb"], "512");
    }

    #[tokio::test]
    async fn context_projection_preserves_non_numeric_tenant_ids() {
        let ctx = context("tenant-1", "user-1");
        assert_eq!(
            ctx.principal.as_ref().map(|p| p.tenant_id()),
            Some("tenant-1")
        );
    }
}
