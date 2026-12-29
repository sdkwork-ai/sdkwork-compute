//! Compute API dependency graph and route contribution.

use async_trait::async_trait;
use axum::http::HeaderMap;
use sdkwork_compute_service::http::{
    AuthenticatedComputeCaller, AuthenticatedComputeHttpState, ComputeAuthenticationError,
    ComputeRequestAuthenticator,
};
use sdkwork_compute_service_host::{
    bootstrap_compute_service_host_from_env, bootstrap_compute_service_host_with_pool,
    migrate_database_from_env as migrate_compute_database_from_env, ComputeServiceHost,
};
use sdkwork_iam_web_adapter::{
    iam_web_request_context_resolver_from_env_for_audiences, IamWebRequestContextResolver,
};
use sdkwork_routes_compute_internal_api::gateway_mount_business;

use crate::context::ComputeDomainContextInjector;
use crate::route_manifest::compute_api_route_manifest;
use sdkwork_web_bootstrap::{ApiAssemblyContribution, ReadinessCheck, ReadinessFuture, WebModule};
use sdkwork_web_core::{
    HttpRouteManifest, WebAuthLevel, WebRequestContextResolver, WebRequestPrincipal, WebSubjectType,
};
use sqlx::PgPool;
use std::sync::Arc;

const OWNER: &str = "sdkwork-compute";
const TITLE: &str = "SDKWork Compute API";

/// Complete Compute contribution plus the pool kept alive by its repository.
pub struct ApiAssembly {
    pub contribution: ApiAssemblyContribution,
    pub pool: Arc<PgPool>,
}

/// Builds a production Compute assembly from the process environment.
pub async fn assemble_api_router() -> Result<ApiAssembly, String> {
    let host = bootstrap_compute_service_host_from_env().await?;
    assemble_service_host(host).await
}

/// Builds a Compute assembly on a caller-owned PostgreSQL pool.
pub async fn assemble_api_router_with_pool(pool: PgPool) -> Result<ApiAssembly, String> {
    let host = bootstrap_compute_service_host_with_pool(pool).await?;
    assemble_service_host(host).await
}

async fn assemble_service_host(host: ComputeServiceHost) -> Result<ApiAssembly, String> {
    let compute = host.service.clone();
    let pool = host.repository_pool.clone();
    let resolver = iam_web_request_context_resolver_from_env_for_audiences(&["sdkwork-compute"])
        .await
        .map_err(|error| format!("Compute IAM resolver bootstrap failed: {error}"))?;
    let authenticator: Arc<dyn ComputeRequestAuthenticator> =
        Arc::new(IamComputeAuthenticator { resolver });
    let app_router = sdkwork_routes_compute_app_api::assembly_business_router(
        sdkwork_routes_compute_app_api::AppState {
            service: compute.clone(),
        },
    );
    let internal_router = gateway_mount_business(AuthenticatedComputeHttpState {
        compute,
        authenticator,
    });
    let router = axum::Router::new()
        .merge(app_router)
        .merge(internal_router);
    let route_manifest = compute_api_route_manifest();
    let readiness_check: Arc<dyn ReadinessCheck> = Arc::new(PgReadiness {
        pool: pool.clone(),
        _service_host: Arc::new(host),
    });
    let contribution = ApiAssemblyContribution::from_manifest(
        OWNER,
        TITLE,
        router,
        route_manifest,
        vec![Arc::new(ComputeDomainContextInjector)],
        readiness_check,
    )?;
    Ok(ApiAssembly { contribution, pool })
}

/// Wraps the contribution as the canonical single-owner Web Module.
pub fn web_module(contribution: ApiAssemblyContribution) -> WebModule {
    WebModule::from_contribution(contribution)
}

/// Returns the complete route inventory published by the route owner.
pub fn route_manifest() -> HttpRouteManifest {
    compute_api_route_manifest()
}

/// Explicit forward database migration entrypoint used by the gateway.
pub async fn migrate_database_from_env() -> Result<(), String> {
    migrate_compute_database_from_env().await
}

#[derive(Clone)]
struct IamComputeAuthenticator {
    resolver: IamWebRequestContextResolver,
}

#[async_trait]
impl ComputeRequestAuthenticator for IamComputeAuthenticator {
    async fn authenticate(
        &self,
        headers: &HeaderMap,
    ) -> Result<AuthenticatedComputeCaller, ComputeAuthenticationError> {
        let ingress = header(headers, "x-sdkwork-ingress-token")
            .ok_or(ComputeAuthenticationError::Unauthorized)?;
        let access =
            header(headers, "access-token").ok_or(ComputeAuthenticationError::Unauthorized)?;
        let ingress_principal = self
            .resolver
            .resolve_api_key(&ingress)
            .await
            .map_err(map_iam_error)?;
        let caller_principal = self
            .resolver
            .resolve_access_token(&access)
            .await
            .map_err(map_iam_error)?;
        if ingress_principal.tenant_id() != caller_principal.tenant_id() {
            return Err(ComputeAuthenticationError::Unauthorized);
        }
        Ok(AuthenticatedComputeCaller {
            tenant_id: caller_principal.tenant_id().to_owned(),
            subject_id: caller_principal.user_id().to_owned(),
            project_id: None,
        })
    }

    async fn authenticate_service(
        &self,
        headers: &HeaderMap,
    ) -> Result<AuthenticatedComputeCaller, ComputeAuthenticationError> {
        let ingress = header(headers, "x-sdkwork-ingress-token")
            .ok_or(ComputeAuthenticationError::Unauthorized)?;
        let access =
            header(headers, "access-token").ok_or(ComputeAuthenticationError::Unauthorized)?;
        let ingress_principal = self
            .resolver
            .resolve_api_key(&ingress)
            .await
            .map_err(map_iam_error)?;
        let service_principal = self
            .resolver
            .resolve_access_token(&access)
            .await
            .map_err(map_iam_error)?;
        service_caller_from_iam(ingress_principal, service_principal)
    }
}

fn service_caller_from_iam(
    ingress_principal: WebRequestPrincipal,
    service_principal: WebRequestPrincipal,
) -> Result<AuthenticatedComputeCaller, ComputeAuthenticationError> {
    if ingress_principal.auth_level() != WebAuthLevel::ApiKey
        || service_principal.subject.subject_type != WebSubjectType::Service
        || ingress_principal.tenant_id() != service_principal.tenant_id()
    {
        return Err(ComputeAuthenticationError::Unauthorized);
    }
    Ok(AuthenticatedComputeCaller {
        tenant_id: service_principal.tenant_id().to_owned(),
        subject_id: service_principal.user_id().to_owned(),
        project_id: None,
    })
}

fn map_iam_error(error: sdkwork_web_core::WebFrameworkError) -> ComputeAuthenticationError {
    use sdkwork_web_core::WebFrameworkErrorKind;
    match error.kind {
        WebFrameworkErrorKind::DependencyUnavailable
        | WebFrameworkErrorKind::InternalServerError => ComputeAuthenticationError::Unavailable,
        _ => ComputeAuthenticationError::Unauthorized,
    }
}

fn header(headers: &HeaderMap, name: &str) -> Option<String> {
    headers
        .get(name)
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_owned)
}

struct PgReadiness {
    pool: Arc<PgPool>,
    _service_host: Arc<ComputeServiceHost>,
}

impl ReadinessCheck for PgReadiness {
    fn check(&self) -> ReadinessFuture<'_> {
        Box::pin(async move {
            sqlx::query_scalar::<_, i32>("SELECT 1")
                .fetch_one(&*self.pool)
                .await
                .map(|_| ())
                .map_err(|error| format!("Compute PostgreSQL is unavailable: {error}"))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn route_manifest_merges_app_and_internal_faces_exactly_once() {
        let manifest = route_manifest();
        assert_eq!(manifest.routes().len(), 18);
        let app_routes: Vec<_> = manifest
            .routes()
            .iter()
            .filter(|route| route.path.starts_with("/app/v3/api/compute/"))
            .collect();
        let internal_routes: Vec<_> = manifest
            .routes()
            .iter()
            .filter(|route| route.path.starts_with("/internal/v3/api/compute/"))
            .collect();
        assert_eq!(app_routes.len(), 14, "app-api face serves fourteen routes");
        assert_eq!(internal_routes.len(), 4, "internal-api face serves four routes");
        assert!(app_routes
            .iter()
            .all(|route| route.auth == sdkwork_web_core::RouteAuth::DualToken));
        assert!(internal_routes
            .iter()
            .all(|route| route.auth.is_ingress_token_credential_mode()));
        assert!(manifest
            .routes()
            .iter()
            .any(|route| route.path.ends_with("provision")));
        assert!(manifest.routes().iter().any(|route| {
            route.path.ends_with("/authorize-workload")
                && route.required_permission == Some("compute.workload.authorize")
        }));
    }

    #[test]
    fn composed_manifest_satisfies_surface_auth_contracts() {
        route_manifest()
            .validate_route_auth_for_surfaces(
                &sdkwork_web_core::WebRequestContextProfile::default(),
            )
            .expect("both composed faces must satisfy their surface auth contracts");
    }

    #[tokio::test]
    async fn tenant_header_alone_does_not_authenticate_compute_calls() {
        let authenticator = IamComputeAuthenticator {
            resolver: IamWebRequestContextResolver::new(None),
        };
        let mut headers = HeaderMap::new();
        headers.insert(
            "x-tenant-id",
            axum::http::HeaderValue::from_static("tenant-from-client"),
        );

        assert_eq!(
            authenticator.authenticate(&headers).await,
            Err(ComputeAuthenticationError::Unauthorized)
        );
    }

    #[test]
    fn service_task_lookup_requires_a_tenant_matched_iam_service_principal() {
        let ingress = WebRequestPrincipal::builder()
            .tenant_id("tenant-1")
            .user_id("service-key")
            .app_id("sdkwork-compute")
            .auth_level(WebAuthLevel::ApiKey)
            .subject_type(WebSubjectType::ApiKey)
            .build();
        let service = WebRequestPrincipal::builder()
            .tenant_id("tenant-1")
            .user_id("service-account-1")
            .app_id("sdkwork-compute")
            .subject_type(WebSubjectType::Service)
            .build();

        assert_eq!(
            service_caller_from_iam(ingress.clone(), service.clone()),
            Ok(AuthenticatedComputeCaller {
                tenant_id: "tenant-1".to_owned(),
                subject_id: "service-account-1".to_owned(),
                project_id: None,
            })
        );

        let mut end_user = service;
        end_user.subject.subject_type = WebSubjectType::User;
        assert_eq!(
            service_caller_from_iam(ingress.clone(), end_user),
            Err(ComputeAuthenticationError::Unauthorized)
        );
        let other_tenant = WebRequestPrincipal::builder()
            .tenant_id("tenant-2")
            .user_id("service-account-2")
            .app_id("sdkwork-compute")
            .subject_type(WebSubjectType::Service)
            .build();
        assert_eq!(
            service_caller_from_iam(ingress, other_tenant),
            Err(ComputeAuthenticationError::Unauthorized)
        );
    }
}
