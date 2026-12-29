//! Typed per-request context injected for Compute app-api handlers.
//!
//! Handlers never parse credentials or identity headers. The composing
//! framework resolves the IAM dual token once into a
//! [`WebRequestContext`](sdkwork_web_core::WebRequestContext) and the
//! assembly projects the verified tenant and caller into this shape
//! (`API_SPEC.md` section 12, `WEB_FRAMEWORK_SPEC.md`).

/// Verified tenant and caller identity for one Compute app-api request.
///
/// Every field is projected from the verified principal by the composing
/// assembly. A handler that receives no extension fails closed rather than
/// inventing a default tenant or owner.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct ComputeAppRequestContext {
    /// Tenant the request is scoped to, from the verified principal.
    pub tenant_id: String,
    /// Verified caller subject; every instance on this face is scoped to it.
    pub subject_id: String,
    /// Resolved project scope, present only when an authoritative project
    /// boundary projected it. Project-scoped mutations fail closed without it.
    pub project_id: Option<String>,
}
