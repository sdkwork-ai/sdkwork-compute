//! Domain context projection for the composed Compute surfaces.
//!
//! One injector serves the composed contribution, branching on the resolved
//! API surface: the dual-token app-api face gets the caller-scoped
//! [`ComputeAppRequestContext`]. The internal-api face authenticates through
//! its own ingress-token authenticator, so it receives no app extension and a
//! handler can never read another surface's identity shape.

use axum::extract::Request;
use sdkwork_routes_compute_app_api::ComputeAppRequestContext;
use sdkwork_web_core::{DomainContextInjector, WebApiSurface, WebRequestContext};

/// Projects the verified web context into the per-surface Compute request
/// context.
#[derive(Clone, Default)]
pub struct ComputeDomainContextInjector;

impl DomainContextInjector for ComputeDomainContextInjector {
    fn inject(&self, request: &mut Request, context: &WebRequestContext) {
        if context.api_surface == WebApiSurface::AppApi {
            if let Some(app_context) = compute_app_context_from_web_request(context) {
                request.extensions_mut().insert(app_context);
            }
        }
    }
}

fn compute_app_context_from_web_request(
    context: &WebRequestContext,
) -> Option<ComputeAppRequestContext> {
    let principal = context.principal.as_ref()?;
    let tenant_id = valid_identifier(principal.tenant_id(), 128)?;
    let subject_id = valid_identifier(principal.user_id(), 256)?;
    // Project scope is not derived from a client header or body. It stays
    // absent until an authoritative project-membership adapter projects it.
    Some(ComputeAppRequestContext {
        tenant_id,
        subject_id,
        project_id: None,
    })
}

fn valid_identifier(value: &str, max_len: usize) -> Option<String> {
    let trimmed = value.trim();
    if trimmed.is_empty()
        || value.len() > max_len
        || value.bytes().any(|byte| byte.is_ascii_control())
    {
        return None;
    }
    Some(trimmed.to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn identifier_validation_keeps_non_numeric_tenant_ids() {
        assert_eq!(Some("tenant-1".to_owned()), valid_identifier("tenant-1", 128));
        assert_eq!(None, valid_identifier(" ", 128));
        assert_eq!(None, valid_identifier("bad\nid", 128));
        assert_eq!(None, valid_identifier(&"a".repeat(129), 128));
    }
}
