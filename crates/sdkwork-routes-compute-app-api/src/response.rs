//! Response envelope and problem mapping for the Compute app-api surface.

use axum::{
    http::{HeaderName, HeaderValue, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use sdkwork_utils_rust::{
    offset_list_page_data, OffsetListPageParams, SdkWorkApiResponse, SdkWorkPageData,
    SdkWorkResourceData,
};
use sdkwork_web_core::{
    problem_response, WebFrameworkError, WebFrameworkErrorKind, WebRequestContext,
};
use serde::Serialize;

use crate::errors::ComputeAppApiError;

/// Result alias for handlers.
pub type ApiResult<T> = Result<T, ComputeAppApiError>;

/// Wraps one resource in the standard envelope payload.
#[must_use]
pub fn item_data<T>(item: T) -> SdkWorkResourceData<T> {
    SdkWorkResourceData { item }
}

/// Wraps one exact-total offset page in the standard envelope payload.
#[must_use]
pub fn offset_page_data<T>(
    items: Vec<T>,
    total_items: u64,
    params: OffsetListPageParams,
) -> SdkWorkPageData<T> {
    offset_list_page_data(
        items,
        i64::try_from(total_items).unwrap_or(i64::MAX),
        params,
    )
}

fn attach_trace_header(response: &mut Response, trace_id: &str) {
    if let Ok(value) = HeaderValue::from_str(trace_id) {
        response
            .headers_mut()
            .insert(HeaderName::from_static("x-sdkwork-trace-id"), value);
    }
}

/// Renders one creation result as `201` with the standard envelope.
#[must_use]
pub fn finish_api_created<T: Serialize>(ctx: &WebRequestContext, result: ApiResult<T>) -> Response {
    match result {
        Ok(data) => {
            let trace_id = ctx.resolved_trace_id();
            let envelope = SdkWorkApiResponse::success(data, trace_id.clone());
            let mut response = (StatusCode::CREATED, Json(envelope)).into_response();
            attach_trace_header(&mut response, &trace_id);
            response
        }
        Err(problem) => problem.into_response_for(ctx),
    }
}

/// Renders one handler result as an HTTP response.
#[must_use]
pub fn finish_api_json<T: Serialize>(ctx: &WebRequestContext, result: ApiResult<T>) -> Response {
    match result {
        Ok(data) => {
            let trace_id = ctx.resolved_trace_id();
            let envelope = SdkWorkApiResponse::success(data, trace_id.clone());
            let mut response = (StatusCode::OK, Json(envelope)).into_response();
            attach_trace_header(&mut response, &trace_id);
            response
        }
        Err(problem) => problem.into_response_for(ctx),
    }
}

/// Extension trait so handlers can render a typed result without importing the
/// framework error types.
pub trait ComputeAppApiProblemResponse {
    fn into_response_for(self, ctx: &WebRequestContext) -> Response;
}

impl ComputeAppApiProblemResponse for ComputeAppApiError {
    fn into_response_for(self, ctx: &WebRequestContext) -> Response {
        let kind = match self.status() {
            StatusCode::BAD_REQUEST => WebFrameworkErrorKind::BadRequest,
            StatusCode::NOT_FOUND => WebFrameworkErrorKind::NotFound,
            StatusCode::CONFLICT => WebFrameworkErrorKind::Conflict,
            StatusCode::FORBIDDEN => WebFrameworkErrorKind::Forbidden,
            StatusCode::SERVICE_UNAVAILABLE => WebFrameworkErrorKind::DependencyUnavailable,
            _ => WebFrameworkErrorKind::InternalServerError,
        };
        let error = WebFrameworkError {
            kind,
            message: self.message().to_owned(),
            retry_after_seconds: None,
            auth_profile: None,
            failed_stage: None,
            reason: None,
        };
        let response = problem_response(&error, ctx.problem_correlation());
        if response.status().is_server_error() {
            tracing::error!(
                status = %response.status(),
                trace_id = %ctx.resolved_trace_id(),
                error = self.message(),
                "compute app-api request failed with a server fault"
            );
        }
        response
    }
}
