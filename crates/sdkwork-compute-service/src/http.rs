//! Internal HTTP surface for the compute domain (`/internal/v3/api/compute/*`).
//!
//! This is an internal scaffolding surface, not a production tenant lifecycle
//! API. It reads tenant scope from `X-Tenant-Id`, emits placeholder trace ids,
//! and does not execute provider operations. Production routes require the
//! framework-resolved request context and durable lifecycle task service.

use axum::{
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post, put},
    Json, Router,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::sync::Arc;
use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;

use crate::lifecycle_task::{RuntimeOperationTask, RuntimeWorkloadAuthorizationRequest};
use crate::model::{ComputeAllocation, ComputeInstance, ComputeNode};
use crate::provisioning::ComputeProvisionRequest;
use crate::service::ComputeService;

/// Shared application state for the compute HTTP surface.
pub type ComputeHttpState = Arc<ComputeService>;

/// Caller scope resolved by the platform authentication boundary.
///
/// Compute does not parse credentials itself. A process host must inject an
/// implementation of [`ComputeRequestAuthenticator`] backed by the platform
/// IAM/token verifier before mounting the authenticated routes.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AuthenticatedComputeCaller {
    pub tenant_id: String,
    pub subject_id: String,
    pub project_id: Option<String>,
}

/// Sanitized failures returned by the host authentication adapter.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ComputeAuthenticationError {
    /// The credential is absent or does not authorize the caller.
    Unauthorized,
    /// The authority required to verify the credential is unavailable.
    Unavailable,
}

/// Framework/platform authentication port for the public Compute routes.
#[async_trait::async_trait]
pub trait ComputeRequestAuthenticator: Send + Sync {
    async fn authenticate(
        &self,
        headers: &HeaderMap,
    ) -> Result<AuthenticatedComputeCaller, ComputeAuthenticationError>;

    /// Authenticates a service principal for cross-service task queries.
    /// Implementations deny this by default until they can prove service type.
    async fn authenticate_service(
        &self,
        _headers: &HeaderMap,
    ) -> Result<AuthenticatedComputeCaller, ComputeAuthenticationError> {
        Err(ComputeAuthenticationError::Unauthorized)
    }
}

/// State for the authenticated Compute command/query routes.
#[derive(Clone)]
pub struct AuthenticatedComputeHttpState {
    pub compute: ComputeHttpState,
    pub authenticator: Arc<dyn ComputeRequestAuthenticator>,
}

// ---------- Envelope (API_SPEC sections 14/15) ----------

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ItemData<T> {
    item: T,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct PageData<T> {
    items: Vec<T>,
    page_info: PageInfo,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct PageInfo {
    mode: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    total_items: Option<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ApiEnvelope<T: Serialize> {
    code: i32,
    data: T,
    trace_id: String,
}

/// ProblemDetail per API_SPEC section 15 (`application/problem+json`).
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ProblemDetail {
    #[serde(rename = "type")]
    type_uri: String,
    title: String,
    status: u16,
    detail: String,
    code: i32,
    trace_id: String,
}

fn envelope<T: Serialize>(data: T) -> ApiEnvelope<T> {
    ApiEnvelope {
        code: 0,
        data,
        trace_id: "00000000-0000-0000-0000-000000000000".to_string(),
    }
}

fn problem(status: StatusCode, code: i32, detail: &str) -> ProblemDetail {
    ProblemDetail {
        type_uri: format!("https://docs.sdkwork.com/problems/{code}"),
        title: "validation failed".to_string(),
        status: status.as_u16(),
        detail: detail.to_string(),
        code,
        trace_id: "00000000-0000-0000-0000-000000000000".to_string(),
    }
}

struct ApiProblem {
    status: StatusCode,
    body: ProblemDetail,
}

impl IntoResponse for ApiProblem {
    fn into_response(self) -> Response {
        (self.status, Json(self.body)).into_response()
    }
}

fn from_validation(detail: &str) -> ApiProblem {
    ApiProblem {
        status: StatusCode::BAD_REQUEST,
        body: problem(StatusCode::BAD_REQUEST, 40001, detail),
    }
}

fn internal_error(detail: &str) -> ApiProblem {
    ApiProblem {
        status: StatusCode::INTERNAL_SERVER_ERROR,
        body: problem(StatusCode::INTERNAL_SERVER_ERROR, 50001, detail),
    }
}

fn authentication_error(error: ComputeAuthenticationError) -> ApiProblem {
    match error {
        ComputeAuthenticationError::Unauthorized => ApiProblem {
            status: StatusCode::UNAUTHORIZED,
            body: problem(StatusCode::UNAUTHORIZED, 40101, "authentication required"),
        },
        ComputeAuthenticationError::Unavailable => ApiProblem {
            status: StatusCode::SERVICE_UNAVAILABLE,
            body: problem(
                StatusCode::SERVICE_UNAVAILABLE,
                50301,
                "authentication authority unavailable",
            ),
        },
    }
}

fn not_found(detail: &str) -> ApiProblem {
    ApiProblem {
        status: StatusCode::NOT_FOUND,
        body: problem(StatusCode::NOT_FOUND, 40401, detail),
    }
}

fn forbidden(detail: &str) -> ApiProblem {
    ApiProblem {
        status: StatusCode::FORBIDDEN,
        body: problem(StatusCode::FORBIDDEN, 40304, detail),
    }
}

fn require_tenant(header: Option<&str>) -> Result<String, ApiProblem> {
    // Fail closed: the gateway must inject the tenant scope; a missing
    // header must never silently widen to the platform sentinel pool.
    let Some(tenant) = header.map(str::trim) else {
        return Err(from_validation("tenant scope is required"));
    };
    if tenant.is_empty() || tenant.len() > 128 {
        return Err(from_validation("tenant scope is invalid"));
    }
    Ok(tenant.to_string())
}

fn now_stamp() -> String {
    OffsetDateTime::now_utc()
        .format(&Rfc3339)
        .unwrap_or_else(|_| "1970-01-01T00:00:00Z".to_string())
}

// ---------- Request bodies ----------

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct NodeUpsertBody {
    #[serde(default)]
    display_name: Option<String>,
    node_kind: String,
    dispatch_endpoint: String,
    #[serde(default)]
    region: Option<String>,
    #[serde(default)]
    assurance_capabilities: Vec<String>,
    #[serde(default)]
    capacity_vcpu: i32,
    #[serde(default)]
    capacity_memory_mb: i64,
    #[serde(default)]
    capacity_disk_mb: i64,
    #[serde(default = "default_max_units")]
    max_units: i32,
    #[serde(default = "default_node_status")]
    status: String,
}

fn default_max_units() -> i32 {
    1
}

fn default_node_status() -> String {
    "registering".to_string()
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct InstanceCreateBody {
    instance_id: String,
    owned_by: String,
    purpose: String,
    #[serde(default)]
    offering_id: Option<String>,
    vcpu: i32,
    memory_mb: i64,
    disk_mb: i64,
    assurance_level: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct AllocationUpsertBody {
    consumer_domain: String,
    consumer_ref: String,
    #[serde(default)]
    instance_id: Option<String>,
    #[serde(default)]
    node_id: Option<String>,
    #[serde(default)]
    requested_target: Option<String>,
    effective_target: String,
    #[serde(default)]
    lease_owner: Option<String>,
    #[serde(default)]
    lease_expires_at: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ListNodesQuery {
    #[serde(default)]
    node_kind: Option<String>,
}

// ---------- Handlers ----------

async fn put_node(
    State(state): State<ComputeHttpState>,
    Path(node_id): Path<String>,
    headers: HeaderMap,
    Json(body): Json<NodeUpsertBody>,
) -> Response {
    let tenant_id = match tenant_scope(&headers) {
        Ok(value) => value,
        Err(problem) => return problem.into_response(),
    };
    let node = ComputeNode {
        tenant_id: tenant_id.clone(),
        node_id: node_id.clone(),
        display_name: body.display_name,
        node_kind: body.node_kind,
        dispatch_endpoint: body.dispatch_endpoint,
        region: body.region,
        availability_zone: None,
        architecture: "x86_64".to_string(),
        pool_id: None,
        gpu_count: 0,
        gpu_type: None,
        assurance_capabilities: body.assurance_capabilities,
        capacity_vcpu: body.capacity_vcpu,
        capacity_memory_mb: body.capacity_memory_mb,
        capacity_disk_mb: body.capacity_disk_mb,
        max_units: body.max_units,
        status: body.status,
        last_heartbeat_at: None,
        health_state: None,
        metadata: Value::Object(serde_json::Map::new()),
        version: 1,
        created_at: now_stamp(),
        updated_at: now_stamp(),
        deleted_at: None,
    };
    if state.register_node(node).await.is_err() {
        return internal_error("compute node could not be registered").into_response();
    }
    let stored = match state.get_node(&tenant_id, &node_id).await {
        Ok(Some(stored)) => stored,
        Ok(None) => {
            return internal_error("compute node could not be read after registration")
                .into_response();
        }
        Err(_) => return internal_error("compute node could not be read").into_response(),
    };
    (StatusCode::OK, Json(envelope(ItemData { item: stored }))).into_response()
}

async fn get_node(
    State(state): State<ComputeHttpState>,
    Path(node_id): Path<String>,
    headers: HeaderMap,
) -> Response {
    let tenant_id = match tenant_scope(&headers) {
        Ok(value) => value,
        Err(problem) => return problem.into_response(),
    };
    match state.get_node(&tenant_id, &node_id).await {
        Ok(Some(node)) => (StatusCode::OK, Json(envelope(ItemData { item: node }))).into_response(),
        Ok(None) => not_found("compute node not found").into_response(),
        Err(_) => internal_error("compute node could not be read").into_response(),
    }
}

async fn list_nodes(
    State(state): State<ComputeHttpState>,
    headers: HeaderMap,
    Query(query): Query<ListNodesQuery>,
) -> Response {
    let tenant_id = match tenant_scope(&headers) {
        Ok(value) => value,
        Err(problem) => return problem.into_response(),
    };
    let items = match state
        .list_eligible_nodes(&tenant_id, query.node_kind.as_deref())
        .await
    {
        Ok(items) => items,
        Err(_) => return internal_error("compute nodes could not be listed").into_response(),
    };
    let total = items.len();
    (
        StatusCode::OK,
        Json(envelope(PageData {
            items,
            page_info: PageInfo {
                mode: "offset",
                total_items: Some(total.to_string()),
            },
        })),
    )
        .into_response()
}

async fn post_instance(
    State(state): State<ComputeHttpState>,
    headers: HeaderMap,
    Json(body): Json<InstanceCreateBody>,
) -> Response {
    let tenant_id = match tenant_scope(&headers) {
        Ok(value) => value,
        Err(problem) => return problem.into_response(),
    };
    let instance = ComputeInstance {
        tenant_id: tenant_id.clone(),
        instance_id: body.instance_id.clone(),
        owned_by: body.owned_by,
        purpose: body.purpose,
        offering_id: body.offering_id,
        node_id: None,
        project_id: None,
        availability_zone: None,
        architecture: "x86_64".to_string(),
        image_id: None,
        provider_instance_id: None,
        provider_type: "docker".to_string(),
        vcpu: body.vcpu,
        memory_mb: body.memory_mb,
        disk_mb: body.disk_mb,
        gpu_count: 0,
        gpu_type: None,
        assurance_level: body.assurance_level,
        state: "pending".to_string(),
        state_reason: None,
        termination_protection: false,
        tags: Value::Object(serde_json::Map::new()),
        expires_at: None,
        renewed_until: None,
        launched_at: None,
        stopped_at: None,
        terminated_at: None,
        endpoints: Vec::new(),
        metrics: Value::Object(serde_json::Map::new()),
        workspace_ref: None,
        last_failure: None,
        version: 1,
        created_at: now_stamp(),
        updated_at: now_stamp(),
        deleted_at: None,
    };
    if state.create_instance(instance).await.is_err() {
        return internal_error("compute instance could not be recorded").into_response();
    }
    let stored = match state.get_instance(&tenant_id, &body.instance_id).await {
        Ok(Some(stored)) => stored,
        Ok(None) => {
            return internal_error("compute instance could not be read after creation")
                .into_response();
        }
        Err(_) => return internal_error("compute instance could not be read").into_response(),
    };
    (
        StatusCode::CREATED,
        Json(envelope(ItemData { item: stored })),
    )
        .into_response()
}

async fn get_instance(
    State(state): State<ComputeHttpState>,
    Path(instance_id): Path<String>,
    headers: HeaderMap,
) -> Response {
    let tenant_id = match tenant_scope(&headers) {
        Ok(value) => value,
        Err(problem) => return problem.into_response(),
    };
    match state.get_instance(&tenant_id, &instance_id).await {
        Ok(Some(instance)) => {
            (StatusCode::OK, Json(envelope(ItemData { item: instance }))).into_response()
        }
        Ok(None) => not_found("compute instance not found").into_response(),
        Err(_) => internal_error("compute instance could not be read").into_response(),
    }
}

async fn put_allocation(
    State(state): State<ComputeHttpState>,
    Path(allocation_id): Path<String>,
    headers: HeaderMap,
    Json(body): Json<AllocationUpsertBody>,
) -> Response {
    let tenant_id = match tenant_scope(&headers) {
        Ok(value) => value,
        Err(problem) => return problem.into_response(),
    };
    let allocation = ComputeAllocation {
        tenant_id: tenant_id.clone(),
        allocation_id: allocation_id.clone(),
        consumer_domain: body.consumer_domain,
        consumer_ref: body.consumer_ref,
        instance_id: body.instance_id,
        node_id: body.node_id,
        requested_target: body.requested_target,
        effective_target: body.effective_target,
        allocation_state: "active".to_string(),
        lease_owner: body.lease_owner,
        lease_expires_at: body.lease_expires_at,
        fencing_generation: 0,
        is_current: true,
        version: 1,
        created_at: now_stamp(),
        updated_at: now_stamp(),
    };
    if state.record_allocation(allocation).await.is_err() {
        return internal_error("compute allocation could not be recorded").into_response();
    }
    let stored = match state.get_allocation(&tenant_id, &allocation_id).await {
        Ok(Some(stored)) => stored,
        Ok(None) => {
            return internal_error("compute allocation could not be read after recording")
                .into_response();
        }
        Err(_) => return internal_error("compute allocation could not be read").into_response(),
    };
    (StatusCode::OK, Json(envelope(ItemData { item: stored }))).into_response()
}

async fn get_allocation(
    State(state): State<ComputeHttpState>,
    Path(allocation_id): Path<String>,
    headers: HeaderMap,
) -> Response {
    let tenant_id = match tenant_scope(&headers) {
        Ok(value) => value,
        Err(problem) => return problem.into_response(),
    };
    match state.get_allocation(&tenant_id, &allocation_id).await {
        Ok(Some(allocation)) => (
            StatusCode::OK,
            Json(envelope(ItemData { item: allocation })),
        )
            .into_response(),
        Ok(None) => not_found("compute allocation not found").into_response(),
        Err(_) => internal_error("compute allocation could not be read").into_response(),
    }
}

async fn post_reconcile(State(state): State<ComputeHttpState>, headers: HeaderMap) -> Response {
    let tenant_id = match tenant_scope(&headers) {
        Ok(value) => value,
        Err(problem) => return problem.into_response(),
    };
    let reconciled = match state
        .reconcile_expired_allocations(&tenant_id, &now_stamp(), 100)
        .await
    {
        Ok(reconciled) => reconciled,
        Err(_) => return internal_error("allocation reconciliation failed").into_response(),
    };
    (
        StatusCode::OK,
        Json(envelope(ItemData {
            item: serde_json::json!({ "reconciled": reconciled }),
        })),
    )
        .into_response()
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ProvisionedData {
    instance: ComputeInstance,
    allocation: ComputeAllocation,
    runtime_task: RuntimeOperationTask,
}

async fn authenticate_caller(
    state: &AuthenticatedComputeHttpState,
    headers: &HeaderMap,
) -> Result<AuthenticatedComputeCaller, ApiProblem> {
    let caller = state
        .authenticator
        .authenticate(headers)
        .await
        .map_err(authentication_error)?;
    validate_caller(caller)
}

async fn authenticate_service_caller(
    state: &AuthenticatedComputeHttpState,
    headers: &HeaderMap,
) -> Result<AuthenticatedComputeCaller, ApiProblem> {
    let caller = state
        .authenticator
        .authenticate_service(headers)
        .await
        .map_err(authentication_error)?;
    validate_caller(caller)
}

fn validate_caller(
    caller: AuthenticatedComputeCaller,
) -> Result<AuthenticatedComputeCaller, ApiProblem> {
    if caller.tenant_id.trim().is_empty()
        || caller.subject_id.trim().is_empty()
        || caller.tenant_id.len() > 128
        || caller.subject_id.len() > 256
        || caller.tenant_id.bytes().any(|byte| byte.is_ascii_control())
        || caller
            .subject_id
            .bytes()
            .any(|byte| byte.is_ascii_control())
        || caller.project_id.as_deref().is_some_and(|project| {
            project.trim().is_empty()
                || project.len() > 256
                || project.bytes().any(|byte| byte.is_ascii_control())
        })
    {
        return Err(authentication_error(
            ComputeAuthenticationError::Unavailable,
        ));
    }
    Ok(caller)
}

async fn post_authenticated_provision(
    State(state): State<AuthenticatedComputeHttpState>,
    headers: HeaderMap,
    Json(body): Json<ComputeProvisionRequest>,
) -> Response {
    let caller = match authenticate_caller(&state, &headers).await {
        Ok(caller) => caller,
        Err(problem) => return problem.into_response(),
    };
    if body.tenant_id != caller.tenant_id
        || body.subject_id != caller.subject_id
        || body.project_id != caller.project_id
    {
        return ApiProblem {
            status: StatusCode::FORBIDDEN,
            body: problem(
                StatusCode::FORBIDDEN,
                40301,
                "caller scope does not match request",
            ),
        }
        .into_response();
    }
    let provisioned = match state.compute.provision(body).await {
        Ok(provisioned) => provisioned,
        Err(crate::error::ComputeRepositoryError::NoCapacity) => {
            return ApiProblem {
                status: StatusCode::CONFLICT,
                body: problem(
                    StatusCode::CONFLICT,
                    40901,
                    "compute capacity is unavailable",
                ),
            }
            .into_response();
        }
        Err(crate::error::ComputeRepositoryError::QuotaExceeded) => {
            return ApiProblem {
                status: StatusCode::CONFLICT,
                body: problem(
                    StatusCode::CONFLICT,
                    40904,
                    "configured compute resource quota is exceeded",
                ),
            }
            .into_response();
        }
        Err(crate::error::ComputeRepositoryError::IdempotencyConflict) => {
            return ApiProblem {
                status: StatusCode::CONFLICT,
                body: problem(
                    StatusCode::CONFLICT,
                    40902,
                    "operation idempotency conflict",
                ),
            }
            .into_response();
        }
        Err(crate::error::ComputeRepositoryError::ProvisioningConflict) => {
            return ApiProblem {
                status: StatusCode::CONFLICT,
                body: problem(StatusCode::CONFLICT, 40903, "compute provisioning conflict"),
            }
            .into_response();
        }
        Err(crate::error::ComputeRepositoryError::InvalidRuntimeOperation) => {
            return from_validation("compute provisioning request is invalid").into_response();
        }
        Err(_) => return internal_error("compute provisioning failed").into_response(),
    };
    (
        StatusCode::ACCEPTED,
        Json(envelope(ItemData {
            item: ProvisionedData {
                instance: provisioned.instance,
                allocation: provisioned.allocation,
                runtime_task: provisioned.runtime_task,
            },
        })),
    )
        .into_response()
}

async fn get_authenticated_runtime_operation(
    State(state): State<AuthenticatedComputeHttpState>,
    Path(operation_id): Path<String>,
    headers: HeaderMap,
) -> Response {
    let caller = match authenticate_caller(&state, &headers).await {
        Ok(caller) => caller,
        Err(problem) => return problem.into_response(),
    };
    let task = match state
        .compute
        .get_runtime_operation(&caller.tenant_id, &operation_id)
        .await
    {
        Ok(Some(task)) => task,
        Ok(None) => return not_found("compute runtime operation not found").into_response(),
        Err(_) => {
            return internal_error("compute runtime operation could not be read").into_response()
        }
    };
    if task.request.context.subject_id != caller.subject_id
        || task.request.context.project_id != caller.project_id
    {
        return not_found("compute runtime operation not found").into_response();
    }
    (StatusCode::OK, Json(envelope(ItemData { item: task }))).into_response()
}

async fn get_service_authorized_runtime_operation(
    State(state): State<AuthenticatedComputeHttpState>,
    Path((task_id, operation_id)): Path<(String, String)>,
    headers: HeaderMap,
) -> Response {
    let caller = match authenticate_service_caller(&state, &headers).await {
        Ok(caller) => caller,
        Err(problem) => return problem.into_response(),
    };
    let task = match state
        .compute
        .get_runtime_operation_for_task(&caller.tenant_id, &task_id, &operation_id)
        .await
    {
        Ok(Some(task)) => task,
        Ok(None) => return not_found("compute runtime operation not found").into_response(),
        Err(_) => {
            return internal_error("compute runtime operation could not be read").into_response()
        }
    };
    (StatusCode::OK, Json(envelope(ItemData { item: task }))).into_response()
}

#[derive(Serialize)]
struct AcceptedData {
    accepted: bool,
}

async fn post_service_authorized_workload(
    State(state): State<AuthenticatedComputeHttpState>,
    Path((task_id, operation_id)): Path<(String, String)>,
    headers: HeaderMap,
    Json(target): Json<RuntimeWorkloadAuthorizationRequest>,
) -> Response {
    let caller = match authenticate_service_caller(&state, &headers).await {
        Ok(caller) => caller,
        Err(problem) => return problem.into_response(),
    };
    match state
        .compute
        .authorize_runtime_workload(&caller.tenant_id, &task_id, &operation_id, &target)
        .await
    {
        Ok(true) => (
            StatusCode::OK,
            Json(envelope(AcceptedData { accepted: true })),
        )
            .into_response(),
        Ok(false) => forbidden("compute workload target is not authorized").into_response(),
        Err(crate::error::ComputeRepositoryError::InvalidRuntimeOperation) => {
            from_validation("compute workload authorization request is invalid").into_response()
        }
        Err(_) => {
            internal_error("compute workload authorization could not be checked").into_response()
        }
    }
}

fn tenant_scope(headers: &HeaderMap) -> Result<String, ApiProblem> {
    require_tenant(
        headers
            .get("x-tenant-id")
            .and_then(|value| value.to_str().ok()),
    )
}

/// Builds the internal compute router (`/internal/v3/api/compute/*`).
pub fn build_internal_routes(state: ComputeHttpState) -> Router {
    Router::new()
        .route(
            "/internal/v3/api/compute/nodes/{nodeId}",
            put(put_node).get(get_node),
        )
        .route("/internal/v3/api/compute/nodes", get(list_nodes))
        .route("/internal/v3/api/compute/instances", post(post_instance))
        .route(
            "/internal/v3/api/compute/instances/{instanceId}",
            get(get_instance),
        )
        .route(
            "/internal/v3/api/compute/allocations/{allocationId}",
            put(put_allocation).get(get_allocation),
        )
        .route(
            "/internal/v3/api/compute/allocations/reconcile",
            post(post_reconcile),
        )
        .with_state(state)
}

/// Builds the authenticated Compute command/query routes.
///
/// The caller authenticator is mandatory and supplied by the process host.
/// This route set is intentionally separate from [`build_internal_routes`],
/// whose legacy tenant-header surface remains a migration/diagnostic API.
pub fn build_authenticated_routes(state: AuthenticatedComputeHttpState) -> Router {
    Router::new()
        .route(
            "/internal/v3/api/compute/provision",
            post(post_authenticated_provision),
        )
        .route(
            "/internal/v3/api/compute/runtime-operations/{operationId}",
            get(get_authenticated_runtime_operation),
        )
        .route(
            "/internal/v3/api/compute/runtime-tasks/{taskId}/operations/{operationId}",
            get(get_service_authorized_runtime_operation),
        )
        .route(
            "/internal/v3/api/compute/runtime-tasks/{taskId}/operations/{operationId}/authorize-workload",
            post(post_service_authorized_workload),
        )
        .with_state(state)
}

#[cfg(test)]
mod tests {
    #![allow(clippy::expect_used, clippy::unwrap_used)]

    use super::*;
    use crate::repository::ComputeRepository;
    use crate::repository::InMemoryComputeRepository;
    use axum::body::Body;
    use axum::http::Request;
    use tower::ServiceExt;

    struct TestAuthenticator;

    #[async_trait::async_trait]
    impl ComputeRequestAuthenticator for TestAuthenticator {
        async fn authenticate(
            &self,
            headers: &HeaderMap,
        ) -> Result<AuthenticatedComputeCaller, ComputeAuthenticationError> {
            if headers
                .get("authorization")
                .and_then(|value| value.to_str().ok())
                != Some("Bearer test-token")
            {
                return Err(ComputeAuthenticationError::Unauthorized);
            }
            Ok(AuthenticatedComputeCaller {
                tenant_id: "10".to_owned(),
                subject_id: "subject-10".to_owned(),
                project_id: Some("project-1".to_owned()),
            })
        }

        async fn authenticate_service(
            &self,
            headers: &HeaderMap,
        ) -> Result<AuthenticatedComputeCaller, ComputeAuthenticationError> {
            if headers
                .get("authorization")
                .and_then(|value| value.to_str().ok())
                != Some("Bearer test-token")
            {
                return Err(ComputeAuthenticationError::Unauthorized);
            }
            Ok(AuthenticatedComputeCaller {
                tenant_id: "10".to_owned(),
                subject_id: "service-10".to_owned(),
                project_id: None,
            })
        }
    }

    fn test_app() -> (Router, Arc<ComputeService>) {
        let service = Arc::new(ComputeService::new(Arc::new(
            InMemoryComputeRepository::new(),
        )));
        (build_internal_routes(service.clone()), service)
    }

    async fn put_node(app: &Router, node_id: &str, status: &str) -> StatusCode {
        let body = serde_json::json!({
            "nodeKind": "docker",
            "dispatchEndpoint": "unix:///run/docker.sock",
            "assuranceCapabilities": ["container"],
            "capacityVcpu": 8,
            "capacityMemoryMb": 16384,
            "capacityDiskMb": 102400,
            "maxUnits": 4,
            "status": status
        });
        let request = Request::builder()
            .method("PUT")
            .uri(format!("/internal/v3/api/compute/nodes/{node_id}"))
            .header("content-type", "application/json")
            .header("x-tenant-id", "10")
            .body(Body::from(body.to_string()))
            .unwrap();
        let response = app.clone().oneshot(request).await.unwrap();
        response.status()
    }

    #[tokio::test]
    async fn node_upsert_get_list_roundtrip() {
        let (app, _service) = test_app();
        assert_eq!(
            put_node(&app, "node.docker-01", "active").await,
            StatusCode::OK
        );

        let request = Request::builder()
            .method("GET")
            .uri("/internal/v3/api/compute/nodes/node.docker-01")
            .header("x-tenant-id", "10")
            .body(Body::empty())
            .unwrap();
        let response = app.clone().oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);

        let request = Request::builder()
            .method("GET")
            .uri("/internal/v3/api/compute/nodes?nodeKind=docker")
            .header("x-tenant-id", "10")
            .body(Body::empty())
            .unwrap();
        let response = app.oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn draining_node_drops_out_of_the_eligible_list() {
        let (app, _service) = test_app();
        assert_eq!(put_node(&app, "node.1", "active").await, StatusCode::OK);

        let request = Request::builder()
            .method("GET")
            .uri("/internal/v3/api/compute/nodes")
            .header("x-tenant-id", "10")
            .body(Body::empty())
            .unwrap();
        let response = app.clone().oneshot(request).await.unwrap();
        let body = to_bytes(response).await;
        assert_eq!(body["data"]["items"].as_array().unwrap().len(), 1);

        assert_eq!(put_node(&app, "node.1", "draining").await, StatusCode::OK);

        let request = Request::builder()
            .method("GET")
            .uri("/internal/v3/api/compute/nodes")
            .header("x-tenant-id", "10")
            .body(Body::empty())
            .unwrap();
        let response = app.oneshot(request).await.unwrap();
        let body = to_bytes(response).await;
        assert_eq!(body["data"]["items"].as_array().unwrap().len(), 0);
    }

    #[tokio::test]
    async fn missing_tenant_scope_is_rejected() {
        let (app, _service) = test_app();
        let request = Request::builder()
            .method("GET")
            .uri("/internal/v3/api/compute/nodes/node.missing")
            .body(Body::empty())
            .unwrap();
        let response = app.oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn unknown_node_reads_as_404_problem() {
        let (app, _service) = test_app();
        let request = Request::builder()
            .method("GET")
            .uri("/internal/v3/api/compute/nodes/node.missing")
            .header("x-tenant-id", "10")
            .body(Body::empty())
            .unwrap();
        let response = app.oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn instance_create_get_roundtrip() {
        let (app, _service) = test_app();
        let body = serde_json::json!({
            "instanceId": "instance.1",
            "ownedBy": "user.100",
            "purpose": "sandbox",
            "vcpu": 2,
            "memoryMb": 2048,
            "diskMb": 20480,
            "assuranceLevel": "container"
        });
        let request = Request::builder()
            .method("POST")
            .uri("/internal/v3/api/compute/instances")
            .header("content-type", "application/json")
            .header("x-tenant-id", "10")
            .body(Body::from(body.to_string()))
            .unwrap();
        let response = app.clone().oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::CREATED);

        let request = Request::builder()
            .method("GET")
            .uri("/internal/v3/api/compute/instances/instance.1")
            .header("x-tenant-id", "10")
            .body(Body::empty())
            .unwrap();
        let response = app.oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn allocation_put_get_and_reconcile_roundtrip() {
        let (app, service) = test_app();
        let body = serde_json::json!({
            "consumerDomain": "agents",
            "consumerRef": "session.test",
            "requestedTarget": "cloud",
            "effectiveTarget": "cloud",
            "leaseOwner": "worker-1",
            "leaseExpiresAt": "2026-10-03T00:00:00Z"
        });
        let request = Request::builder()
            .method("PUT")
            .uri("/internal/v3/api/compute/allocations/allocation.1")
            .header("content-type", "application/json")
            .header("x-tenant-id", "10")
            .body(Body::from(body.to_string()))
            .unwrap();
        let response = app.clone().oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);

        let request = Request::builder()
            .method("GET")
            .uri("/internal/v3/api/compute/allocations/allocation.1")
            .header("x-tenant-id", "10")
            .body(Body::empty())
            .unwrap();
        let response = app.clone().oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);

        // A future as_of finds nothing expired; a past as_of expires it.
        assert_eq!(
            service
                .reconcile_expired_allocations("10", "2026-10-02T00:00:00Z", 10)
                .await
                .expect("future reconciliation succeeds"),
            0
        );
        assert_eq!(
            service
                .reconcile_expired_allocations("10", "2026-10-04T00:00:00Z", 10)
                .await
                .expect("expired allocation reconciliation succeeds"),
            1
        );

        let request = Request::builder()
            .method("GET")
            .uri("/internal/v3/api/compute/allocations/allocation.1")
            .header("x-tenant-id", "10")
            .body(Body::empty())
            .unwrap();
        let response = app.oneshot(request).await.unwrap();
        let body = to_bytes(response).await;
        assert_eq!(body["data"]["item"]["allocationState"], "expired");
    }

    #[tokio::test]
    async fn authenticated_provision_requires_authority_and_returns_task() {
        let service = Arc::new(ComputeService::new(Arc::new(
            InMemoryComputeRepository::new(),
        )));
        let legacy = build_internal_routes(service.clone());
        assert_eq!(
            put_node(&legacy, "node.auth", "active").await,
            StatusCode::OK
        );
        let app = build_authenticated_routes(AuthenticatedComputeHttpState {
            compute: service.clone(),
            authenticator: Arc::new(TestAuthenticator),
        });
        let body = serde_json::json!({
            "tenantId": "10",
            "subjectId": "subject-10",
            "projectId": "project-1",
            "correlationId": "corr-auth",
            "taskId": "task-auth",
            "operationId": "operation-auth",
            "idempotencyKey": "idem-auth",
            "instanceId": "instance-auth",
            "allocationId": "allocation-auth",
            "consumerDomain": "custom",
            "consumerRef": "deployment-auth",
            "purpose": "custom",
            "providerType": "docker",
            "nodeKind": "docker",
            "assuranceLevel": "container",
            "requestedTarget": "in_process",
            "vcpu": 1,
            "memoryMb": 512,
            "diskMb": 1024,
            "image": "registry.example/app@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "command": ["serve"],
            "deadlineUnixMs": 1888000000000_i64
        });
        let request = Request::builder()
            .method("POST")
            .uri("/internal/v3/api/compute/provision")
            .header("content-type", "application/json")
            .body(Body::from(body.to_string()))
            .unwrap();
        let response = app.clone().oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);

        let request = Request::builder()
            .method("POST")
            .uri("/internal/v3/api/compute/provision")
            .header("content-type", "application/json")
            .header("authorization", "Bearer test-token")
            .body(Body::from(body.to_string()))
            .unwrap();
        let response = app.clone().oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::ACCEPTED);
        let payload = to_bytes(response).await;
        assert_eq!(payload["data"]["item"]["instance"]["state"], "pending");

        let request = Request::builder()
            .method("GET")
            .uri("/internal/v3/api/compute/runtime-tasks/task-auth/operations/operation-auth")
            .header("authorization", "Bearer test-token")
            .body(Body::empty())
            .unwrap();
        let response = app.clone().oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let authorized_task = to_bytes(response).await["data"]["item"].clone();
        assert_eq!(authorized_task["taskId"], "task-auth");
        assert_eq!(authorized_task["operationId"], "operation-auth");
        assert_eq!(authorized_task["state"], "queued");
        assert_eq!(
            authorized_task["request"]["context"]["subjectId"],
            "subject-10"
        );

        let request = Request::builder()
            .method("GET")
            .uri("/internal/v3/api/compute/runtime-tasks/task-other/operations/operation-auth")
            .header("authorization", "Bearer test-token")
            .body(Body::empty())
            .unwrap();
        let response = app.clone().oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::NOT_FOUND);

        service
            .configure_resource_quota(crate::ComputeResourceQuota {
                tenant_id: "10".to_owned(),
                project_id: Some("project-1".to_owned()),
                max_instances: 1,
                max_vcpu: 1,
                max_memory_mb: 512,
                max_disk_mb: 1024,
                max_gpu_count: 0,
            })
            .await
            .expect("configure project quota");
        let mut over_quota_body = body;
        over_quota_body["taskId"] = serde_json::json!("task-over-quota");
        over_quota_body["operationId"] = serde_json::json!("operation-over-quota");
        over_quota_body["idempotencyKey"] = serde_json::json!("idem-over-quota");
        over_quota_body["instanceId"] = serde_json::json!("instance-over-quota");
        over_quota_body["allocationId"] = serde_json::json!("allocation-over-quota");
        over_quota_body["consumerRef"] = serde_json::json!("deployment-over-quota");
        let request = Request::builder()
            .method("POST")
            .uri("/internal/v3/api/compute/provision")
            .header("content-type", "application/json")
            .header("authorization", "Bearer test-token")
            .body(Body::from(over_quota_body.to_string()))
            .unwrap();
        let response = app.clone().oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::CONFLICT);
        assert_eq!(to_bytes(response).await["code"], 40904);

        let request = Request::builder()
            .method("GET")
            .uri("/internal/v3/api/compute/runtime-operations/operation-auth")
            .header("authorization", "Bearer test-token")
            .body(Body::empty())
            .unwrap();
        let response = app.oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn service_workload_authorization_requires_an_active_matching_target() {
        let repo = Arc::new(InMemoryComputeRepository::new());
        let service = Arc::new(ComputeService::new(
            Arc::clone(&repo) as Arc<dyn ComputeRepository>
        ));
        let legacy = build_internal_routes(service.clone());
        assert_eq!(
            put_node(&legacy, "node.auth", "active").await,
            StatusCode::OK
        );

        let provision =
            serde_json::from_value::<crate::ComputeProvisionRequest>(serde_json::json!({
                "tenantId": "10",
                "subjectId": "subject-10",
                "projectId": "project-1",
                "correlationId": "corr-workload-auth",
                "taskId": "task-workload-auth",
                "operationId": "operation-workload-auth",
                "idempotencyKey": "idem-workload-auth",
                "instanceId": "instance-workload-auth",
                "allocationId": "allocation-workload-auth",
                "consumerDomain": "custom",
                "consumerRef": "deployment-workload-auth",
                "purpose": "custom",
                "providerType": "docker",
                "nodeKind": "docker",
                "assuranceLevel": "container",
                "requestedTarget": "in_process",
                "vcpu": 1,
                "memoryMb": 512,
                "diskMb": 1024,
                "image": format!("registry.example/app@sha256:{}", "a".repeat(64)),
                "command": ["serve"],
                "deadlineUnixMs": 1888000000000_i64
            }))
            .expect("provision request is valid");
        let provisioned = service
            .provision(provision)
            .await
            .expect("Compute provisioning succeeds");
        let claim = repo
            .claim_next_runtime_operation("worker-workload-auth")
            .await
            .expect("claim succeeds")
            .expect("Create task is queued");
        repo.complete_runtime_operation(
            &claim,
            crate::RuntimeOperationObservation {
                operation_id: claim.request.context.operation_id.clone(),
                instance_id: claim.request.instance_id.clone(),
                fencing_generation: claim.request.context.fencing_generation,
                provider_instance_id: Some("provider-workload-auth".to_owned()),
                outcome: crate::RuntimeOperationOutcome::Applied,
                state: crate::RuntimeObservedState::Created,
                observed_at_unix_ms: 1_888_000_000_001,
                endpoints: Vec::new(),
                metrics: serde_json::Value::Null,
            },
        )
        .await
        .expect("Create task completes");

        let app = build_authenticated_routes(AuthenticatedComputeHttpState {
            compute: service,
            authenticator: Arc::new(TestAuthenticator),
        });
        let path = "/internal/v3/api/compute/runtime-tasks/task-workload-auth/operations/operation-workload-auth/authorize-workload";
        let target = serde_json::json!({
            "subjectId": claim.request.context.subject_id,
            "projectId": claim.request.context.project_id,
            "instanceId": provisioned.instance.instance_id,
            "nodeId": provisioned.instance.node_id,
            "providerType": "docker",
            "providerInstanceId": "provider-workload-auth",
            "fencingGeneration": claim.request.context.fencing_generation,
            "deadlineUnixMs": 1888000000000_i64
        });

        let request = Request::builder()
            .method("POST")
            .uri(path)
            .header("content-type", "application/json")
            .body(Body::from(target.to_string()))
            .unwrap();
        assert_eq!(
            app.clone().oneshot(request).await.unwrap().status(),
            StatusCode::UNAUTHORIZED
        );

        let request = Request::builder()
            .method("POST")
            .uri(path)
            .header("content-type", "application/json")
            .header("authorization", "Bearer test-token")
            .body(Body::from(target.to_string()))
            .unwrap();
        let response = app.clone().oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(to_bytes(response).await["data"]["accepted"], true);

        let mut mismatched_target = target.clone();
        mismatched_target["providerInstanceId"] = serde_json::json!("provider-other");
        let request = Request::builder()
            .method("POST")
            .uri(path)
            .header("content-type", "application/json")
            .header("authorization", "Bearer test-token")
            .body(Body::from(mismatched_target.to_string()))
            .unwrap();
        assert_eq!(
            app.clone().oneshot(request).await.unwrap().status(),
            StatusCode::FORBIDDEN
        );

        let mut mismatched_subject = target.clone();
        mismatched_subject["subjectId"] = serde_json::json!("subject-other");
        let request = Request::builder()
            .method("POST")
            .uri(path)
            .header("content-type", "application/json")
            .header("authorization", "Bearer test-token")
            .body(Body::from(mismatched_subject.to_string()))
            .unwrap();
        assert_eq!(
            app.clone().oneshot(request).await.unwrap().status(),
            StatusCode::FORBIDDEN
        );

        let mut mismatched_project = target.clone();
        mismatched_project["projectId"] = serde_json::json!("project-other");
        let request = Request::builder()
            .method("POST")
            .uri(path)
            .header("content-type", "application/json")
            .header("authorization", "Bearer test-token")
            .body(Body::from(mismatched_project.to_string()))
            .unwrap();
        assert_eq!(
            app.clone().oneshot(request).await.unwrap().status(),
            StatusCode::FORBIDDEN
        );

        let mut expired_target = target;
        expired_target["deadlineUnixMs"] = serde_json::json!(1);
        let request = Request::builder()
            .method("POST")
            .uri(path)
            .header("content-type", "application/json")
            .header("authorization", "Bearer test-token")
            .body(Body::from(expired_target.to_string()))
            .unwrap();
        assert_eq!(
            app.oneshot(request).await.unwrap().status(),
            StatusCode::FORBIDDEN
        );
    }

    async fn to_bytes(response: Response) -> serde_json::Value {
        let bytes = http_body_util::BodyExt::collect(response.into_body())
            .await
            .unwrap()
            .to_bytes();
        serde_json::from_slice(&bytes).expect("json body")
    }
}
