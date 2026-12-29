//! HTTP handlers for the Compute app-api cloud resource surface.
//!
//! Handlers resolve identity from the verified request context, convert the
//! wire payload into a Compute domain command, call [`ComputeService`], and
//! render the result. Validation rules and lifecycle state machines stay in
//! the service so every caller shares the same answers.

use axum::{
    extract::{Extension, Path, Query, State},
    http::{HeaderMap, StatusCode},
    response::Response,
    Json,
};
use sdkwork_compute_service::{
    CatalogFilter, ComputeImage, ComputeOffering, ComputeResourcePool, InstanceLifecycleAction,
    InstanceLifecycleRequest, ListInstancesFilter, RunInstanceRequest,
};
use sdkwork_utils_rust::SdkWorkResourceData;
use sdkwork_web_core::WebRequestContext;

use crate::errors::ComputeAppApiError;
use crate::payloads::{
    CatalogListQuery, ComputeAllocationView, ComputeImageView, ComputeInstanceView,
    ComputeOfferingView, ComputeResourcePoolView, ComputeRuntimeTaskView, InstanceLifecycleBody,
    InstanceLifecycleResultView, InstanceListQuery, RunInstanceBody, RunInstanceResultView,
};
use crate::ports::ComputeAppRequestContext;
use crate::response::{
    finish_api_created, finish_api_json, item_data, offset_page_data,
};
use crate::AppState;

/// Verified identity projected from the request context.
struct VerifiedIdentity {
    tenant_id: String,
    subject_id: String,
    project_id: Option<String>,
}

fn valid_identifier(value: &str, max_len: usize) -> bool {
    let trimmed = value.trim();
    !trimmed.is_empty()
        && value.len() <= max_len
        && !value.bytes().any(|byte| byte.is_ascii_control())
}

fn verified_identity(
    context: &ComputeAppRequestContext,
) -> Result<VerifiedIdentity, ComputeAppApiError> {
    if !valid_identifier(&context.tenant_id, 128) {
        return Err(ComputeAppApiError::new(
            StatusCode::FORBIDDEN,
            "the request tenant is not a usable compute tenant identifier",
        ));
    }
    if !valid_identifier(&context.subject_id, 256) {
        return Err(ComputeAppApiError::new(
            StatusCode::FORBIDDEN,
            "the verified caller principal is not a usable compute owner",
        ));
    }
    if let Some(project_id) = context.project_id.as_deref() {
        if !valid_identifier(project_id, 256) {
            return Err(ComputeAppApiError::new(
                StatusCode::FORBIDDEN,
                "the resolved project scope is not a usable compute project identifier",
            ));
        }
    }
    Ok(VerifiedIdentity {
        tenant_id: context.tenant_id.trim().to_owned(),
        subject_id: context.subject_id.trim().to_owned(),
        project_id: context.project_id.as_deref().map(str::trim).map(str::to_owned),
    })
}

fn idempotency_key(headers: &HeaderMap) -> Result<String, ComputeAppApiError> {
    let raw = headers
        .get("idempotency-key")
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| ComputeAppApiError::bad_request("Idempotency-Key header is required"))?;
    if raw.len() > 128 || raw.bytes().any(|byte| byte.is_ascii_control()) {
        return Err(ComputeAppApiError::bad_request(
            "Idempotency-Key header is invalid",
        ));
    }
    Ok(raw.to_owned())
}

fn trimmed_option(value: &Option<String>) -> Option<String> {
    CatalogListQuery::trimmed(value)
}

fn instance_not_found_if_invalid(instance_id: &str) -> Result<(), ComputeAppApiError> {
    if valid_identifier(instance_id, 128) {
        Ok(())
    } else {
        Err(ComputeAppApiError::instance_not_found())
    }
}

/// `GET /app/v3/api/compute/instances`
pub async fn list_instances(
    ctx: WebRequestContext,
    State(state): State<AppState>,
    Query(query): Query<InstanceListQuery>,
    Extension(context): Extension<ComputeAppRequestContext>,
) -> Response {
    finish_api_json(
        &ctx,
        async {
            let identity = verified_identity(&context)?;
            let (page, state_filter) = query.validated()?;
            let (limit, offset) = page.limit_offset()?;
            let filter = ListInstancesFilter {
                owner: Some(identity.subject_id.clone()),
                state: state_filter,
                availability_zone: trimmed_option(&query.availability_zone),
                instance_type_id: trimmed_option(&query.instance_type_id),
                limit,
                offset,
            };
            let (items, total) = state
                .service
                .list_instances(&identity.tenant_id, &filter)
                .await?;
            let views: Vec<ComputeInstanceView> =
                items.iter().map(ComputeInstanceView::from).collect();
            let total_items = u64::try_from(total).unwrap_or(0);
            Ok(offset_page_data(views, total_items, page.params))
        }
        .await,
    )
}

/// `POST /app/v3/api/compute/instances` (RunInstances).
pub async fn create_instance(
    ctx: WebRequestContext,
    State(state): State<AppState>,
    Extension(context): Extension<ComputeAppRequestContext>,
    headers: HeaderMap,
    Json(body): Json<RunInstanceBody>,
) -> Response {
    finish_api_created(
        &ctx,
        async {
            let identity = verified_identity(&context)?;
            let idempotency_key = idempotency_key(&headers)?;
            let request = RunInstanceRequest {
                tenant_id: identity.tenant_id,
                subject_id: identity.subject_id,
                project_id: identity.project_id,
                idempotency_key,
                instance_type_id: body.instance_type_id,
                image_id: body.image_id,
                availability_zone: body.availability_zone,
                node_id: None,
                purpose: body.purpose,
                consumer_domain: body.consumer_domain,
                consumer_ref: body.consumer_ref,
                requested_target: body.requested_target,
                command: body.command,
                labels: body.labels,
                tags: body.tags,
                lease_expires_at: body.lease_expires_at,
                deadline_unix_ms: body.deadline_unix_ms,
            };
            let launched = state.service.run_instance(request).await?;
            Ok(item_data(RunInstanceResultView {
                instance: ComputeInstanceView::from(&launched.instance),
                allocation: ComputeAllocationView::from(&launched.allocation),
                runtime_task: ComputeRuntimeTaskView::from(&launched.runtime_task),
            }))
        }
        .await,
    )
}

/// `GET /app/v3/api/compute/instances/{instanceId}`
pub async fn retrieve_instance(
    ctx: WebRequestContext,
    State(state): State<AppState>,
    Path(instance_id): Path<String>,
    Extension(context): Extension<ComputeAppRequestContext>,
) -> Response {
    finish_api_json(
        &ctx,
        async {
            let identity = verified_identity(&context)?;
            instance_not_found_if_invalid(&instance_id)?;
            let instance = state
                .service
                .get_instance(&identity.tenant_id, &instance_id)
                .await?
                .filter(|instance| instance.deleted_at.is_none())
                .filter(|instance| instance.owned_by == identity.subject_id)
                .filter(|instance| instance.project_id == identity.project_id)
                .ok_or_else(ComputeAppApiError::instance_not_found)?;
            Ok(item_data(ComputeInstanceView::from(&instance)))
        }
        .await,
    )
}

async fn execute_lifecycle(
    state: &AppState,
    context: &ComputeAppRequestContext,
    headers: &HeaderMap,
    instance_id: String,
    action: InstanceLifecycleAction,
    body: Option<Json<InstanceLifecycleBody>>,
) -> Result<SdkWorkResourceData<InstanceLifecycleResultView>, ComputeAppApiError> {
    let identity = verified_identity(context)?;
    instance_not_found_if_invalid(&instance_id)?;
    let idempotency_key = idempotency_key(headers)?;
    let deadline_unix_ms = body.and_then(|Json(body)| body.deadline_unix_ms);
    let request = InstanceLifecycleRequest {
        tenant_id: identity.tenant_id,
        subject_id: identity.subject_id,
        project_id: identity.project_id,
        instance_id,
        action,
        idempotency_key,
        deadline_unix_ms,
    };
    let result = state
        .service
        .execute_instance_lifecycle(request)
        .await?;
    Ok(item_data(InstanceLifecycleResultView {
        instance: ComputeInstanceView::from(&result.instance),
        runtime_task: ComputeRuntimeTaskView::from(&result.runtime_task),
    }))
}

/// `POST /app/v3/api/compute/instances/{instanceId}/start`
pub async fn start_instance(
    ctx: WebRequestContext,
    State(state): State<AppState>,
    Path(instance_id): Path<String>,
    Extension(context): Extension<ComputeAppRequestContext>,
    headers: HeaderMap,
    body: Option<Json<InstanceLifecycleBody>>,
) -> Response {
    finish_api_json(
        &ctx,
        execute_lifecycle(
            &state,
            &context,
            &headers,
            instance_id,
            InstanceLifecycleAction::Start,
            body,
        )
        .await,
    )
}

/// `POST /app/v3/api/compute/instances/{instanceId}/stop`
pub async fn stop_instance(
    ctx: WebRequestContext,
    State(state): State<AppState>,
    Path(instance_id): Path<String>,
    Extension(context): Extension<ComputeAppRequestContext>,
    headers: HeaderMap,
    body: Option<Json<InstanceLifecycleBody>>,
) -> Response {
    finish_api_json(
        &ctx,
        execute_lifecycle(
            &state,
            &context,
            &headers,
            instance_id,
            InstanceLifecycleAction::Stop,
            body,
        )
        .await,
    )
}

/// `POST /app/v3/api/compute/instances/{instanceId}/reboot`
pub async fn reboot_instance(
    ctx: WebRequestContext,
    State(state): State<AppState>,
    Path(instance_id): Path<String>,
    Extension(context): Extension<ComputeAppRequestContext>,
    headers: HeaderMap,
    body: Option<Json<InstanceLifecycleBody>>,
) -> Response {
    finish_api_json(
        &ctx,
        execute_lifecycle(
            &state,
            &context,
            &headers,
            instance_id,
            InstanceLifecycleAction::Reboot,
            body,
        )
        .await,
    )
}

/// `POST /app/v3/api/compute/instances/{instanceId}/terminate`
pub async fn terminate_instance(
    ctx: WebRequestContext,
    State(state): State<AppState>,
    Path(instance_id): Path<String>,
    Extension(context): Extension<ComputeAppRequestContext>,
    headers: HeaderMap,
    body: Option<Json<InstanceLifecycleBody>>,
) -> Response {
    finish_api_json(
        &ctx,
        execute_lifecycle(
            &state,
            &context,
            &headers,
            instance_id,
            InstanceLifecycleAction::Terminate,
            body,
        )
        .await,
    )
}

/// `GET /app/v3/api/compute/instance_types`
pub async fn list_instance_types(
    ctx: WebRequestContext,
    State(state): State<AppState>,
    Query(query): Query<CatalogListQuery>,
    Extension(context): Extension<ComputeAppRequestContext>,
) -> Response {
    finish_api_json(
        &ctx,
        async {
            let identity = verified_identity(&context)?;
            let page = query.offset()?;
            let (limit, offset) = page.limit_offset()?;
            let filter = CatalogFilter {
                status: query.effective_status(),
                provider_type: trimmed_option(&query.provider_type),
                architecture: trimmed_option(&query.architecture),
                virtualization_type: trimmed_option(&query.virtualization_type),
                limit,
                offset,
            };
            let (items, total) = state
                .service
                .list_offerings(&identity.tenant_id, &filter)
                .await?;
            let views: Vec<ComputeOfferingView> =
                items.iter().map(ComputeOfferingView::from).collect();
            Ok(offset_page_data(
                views,
                u64::try_from(total).unwrap_or(0),
                page.params,
            ))
        }
        .await,
    )
}

/// `GET /app/v3/api/compute/instance_types/{instanceTypeId}`
pub async fn retrieve_instance_type(
    ctx: WebRequestContext,
    State(state): State<AppState>,
    Path(instance_type_id): Path<String>,
    Extension(context): Extension<ComputeAppRequestContext>,
) -> Response {
    finish_api_json(
        &ctx,
        async {
            let identity = verified_identity(&context)?;
            let offering = state
                .service
                .get_offering(&identity.tenant_id, &instance_type_id)
                .await?
                .filter(ComputeOffering::is_active)
                .ok_or_else(|| ComputeAppApiError::not_found("compute instance type does not exist"))?;
            Ok(item_data(ComputeOfferingView::from(&offering)))
        }
        .await,
    )
}

/// `GET /app/v3/api/compute/images`
pub async fn list_images(
    ctx: WebRequestContext,
    State(state): State<AppState>,
    Query(query): Query<CatalogListQuery>,
    Extension(context): Extension<ComputeAppRequestContext>,
) -> Response {
    finish_api_json(
        &ctx,
        async {
            let identity = verified_identity(&context)?;
            let page = query.offset()?;
            let (limit, offset) = page.limit_offset()?;
            let filter = CatalogFilter {
                status: query.effective_status(),
                provider_type: trimmed_option(&query.provider_type),
                architecture: trimmed_option(&query.architecture),
                virtualization_type: None,
                limit,
                offset,
            };
            let (items, total) = state
                .service
                .list_images(&identity.tenant_id, &filter)
                .await?;
            let views: Vec<ComputeImageView> = items.iter().map(ComputeImageView::from).collect();
            Ok(offset_page_data(
                views,
                u64::try_from(total).unwrap_or(0),
                page.params,
            ))
        }
        .await,
    )
}

/// `GET /app/v3/api/compute/images/{imageId}`
pub async fn retrieve_image(
    ctx: WebRequestContext,
    State(state): State<AppState>,
    Path(image_id): Path<String>,
    Extension(context): Extension<ComputeAppRequestContext>,
) -> Response {
    finish_api_json(
        &ctx,
        async {
            let identity = verified_identity(&context)?;
            let image = state
                .service
                .get_image(&identity.tenant_id, &image_id)
                .await?
                .filter(ComputeImage::is_active)
                .ok_or_else(|| ComputeAppApiError::not_found("compute image does not exist"))?;
            Ok(item_data(ComputeImageView::from(&image)))
        }
        .await,
    )
}

/// `GET /app/v3/api/compute/resource_pools`
pub async fn list_resource_pools(
    ctx: WebRequestContext,
    State(state): State<AppState>,
    Query(query): Query<CatalogListQuery>,
    Extension(context): Extension<ComputeAppRequestContext>,
) -> Response {
    finish_api_json(
        &ctx,
        async {
            let identity = verified_identity(&context)?;
            let page = query.offset()?;
            let (limit, offset) = page.limit_offset()?;
            let filter = CatalogFilter {
                status: query.effective_status(),
                provider_type: trimmed_option(&query.provider_type),
                architecture: None,
                virtualization_type: None,
                limit,
                offset,
            };
            let (items, total) = state
                .service
                .list_resource_pools(&identity.tenant_id, &filter)
                .await?;
            let views: Vec<ComputeResourcePoolView> = items
                .iter()
                .map(ComputeResourcePoolView::from)
                .collect();
            Ok(offset_page_data(
                views,
                u64::try_from(total).unwrap_or(0),
                page.params,
            ))
        }
        .await,
    )
}

/// `GET /app/v3/api/compute/resource_pools/{poolId}`
pub async fn retrieve_resource_pool(
    ctx: WebRequestContext,
    State(state): State<AppState>,
    Path(pool_id): Path<String>,
    Extension(context): Extension<ComputeAppRequestContext>,
) -> Response {
    finish_api_json(
        &ctx,
        async {
            let identity = verified_identity(&context)?;
            let pool = state
                .service
                .get_resource_pool(&identity.tenant_id, &pool_id)
                .await?
                .filter(ComputeResourcePool::is_active)
                .ok_or_else(|| ComputeAppApiError::not_found("compute resource pool does not exist"))?;
            Ok(item_data(ComputeResourcePoolView::from(&pool)))
        }
        .await,
    )
}

/// `GET /app/v3/api/compute/runtime_operations/{operationId}`
pub async fn retrieve_runtime_operation(
    ctx: WebRequestContext,
    State(state): State<AppState>,
    Path(operation_id): Path<String>,
    Extension(context): Extension<ComputeAppRequestContext>,
) -> Response {
    finish_api_json(
        &ctx,
        async {
            let identity = verified_identity(&context)?;
            if !valid_identifier(&operation_id, 256) {
                return Err(ComputeAppApiError::not_found(
                    "compute runtime operation does not exist",
                ));
            }
            let task = state
                .service
                .get_runtime_operation(&identity.tenant_id, &operation_id)
                .await?
                .filter(|task| task.request.context.subject_id == identity.subject_id)
                .filter(|task| task.request.context.project_id == identity.project_id)
                .ok_or_else(|| {
                    ComputeAppApiError::not_found("compute runtime operation does not exist")
                })?;
            Ok(item_data(ComputeRuntimeTaskView::from(&task)))
        }
        .await,
    )
}


