//! Route manifest for the Compute app-api cloud resource surface.
//!
//! Every route is a dual-token route: tenant, caller, and any project scope
//! come from the verified IAM principal resolved by the composing gateway,
//! never from client-writable headers or body fields.

use sdkwork_web_core::{HttpMethod, HttpRoute, HttpRouteManifest};

use crate::paths;

/// `GET` over the caller's own instances.
pub const PERM_INSTANCES_READ: &str = "compute.instances.read";
/// `POST` RunInstances under the verified caller.
pub const PERM_INSTANCES_CREATE: &str = "compute.instances.create";
/// `POST` start command on a caller-owned instance.
pub const PERM_INSTANCES_START: &str = "compute.instances.start";
/// `POST` stop command on a caller-owned instance.
pub const PERM_INSTANCES_STOP: &str = "compute.instances.stop";
/// `POST` reboot command on a caller-owned instance.
pub const PERM_INSTANCES_REBOOT: &str = "compute.instances.reboot";
/// `POST` terminate command on a caller-owned instance.
pub const PERM_INSTANCES_TERMINATE: &str = "compute.instances.terminate";
/// `GET` over the tenant instance type, image, and resource pool catalog.
pub const PERM_CATALOG_READ: &str = "compute.catalog.read";
/// `GET` over the caller's own durable runtime operations.
pub const PERM_RUNTIME_READ: &str = "compute.runtime.read";

const fn compute_app_route(
    method: HttpMethod,
    path: &'static str,
    operation_id: &'static str,
    permission: &'static str,
) -> HttpRoute {
    HttpRoute::dual_token(method, path, "compute", operation_id)
        .with_required_permission(permission)
        .with_idempotent(matches!(
            method,
            HttpMethod::Post
        ))
}

const HTTP_ROUTES: &[HttpRoute] = &[
    compute_app_route(
        HttpMethod::Get,
        paths::INSTANCES,
        "instances.list",
        PERM_INSTANCES_READ,
    ),
    compute_app_route(
        HttpMethod::Post,
        paths::INSTANCES,
        "instances.create",
        PERM_INSTANCES_CREATE,
    ),
    compute_app_route(
        HttpMethod::Get,
        paths::INSTANCE,
        "instances.retrieve",
        PERM_INSTANCES_READ,
    ),
    compute_app_route(
        HttpMethod::Post,
        paths::INSTANCE_START,
        "instances.start",
        PERM_INSTANCES_START,
    ),
    compute_app_route(
        HttpMethod::Post,
        paths::INSTANCE_STOP,
        "instances.stop",
        PERM_INSTANCES_STOP,
    ),
    compute_app_route(
        HttpMethod::Post,
        paths::INSTANCE_REBOOT,
        "instances.reboot",
        PERM_INSTANCES_REBOOT,
    ),
    compute_app_route(
        HttpMethod::Post,
        paths::INSTANCE_TERMINATE,
        "instances.terminate",
        PERM_INSTANCES_TERMINATE,
    ),
    compute_app_route(
        HttpMethod::Get,
        paths::INSTANCE_TYPES,
        "instanceTypes.list",
        PERM_CATALOG_READ,
    ),
    compute_app_route(
        HttpMethod::Get,
        paths::INSTANCE_TYPE,
        "instanceTypes.retrieve",
        PERM_CATALOG_READ,
    ),
    compute_app_route(
        HttpMethod::Get,
        paths::IMAGES,
        "images.list",
        PERM_CATALOG_READ,
    ),
    compute_app_route(
        HttpMethod::Get,
        paths::IMAGE,
        "images.retrieve",
        PERM_CATALOG_READ,
    ),
    compute_app_route(
        HttpMethod::Get,
        paths::RESOURCE_POOLS,
        "resourcePools.list",
        PERM_CATALOG_READ,
    ),
    compute_app_route(
        HttpMethod::Get,
        paths::RESOURCE_POOL,
        "resourcePools.retrieve",
        PERM_CATALOG_READ,
    ),
    compute_app_route(
        HttpMethod::Get,
        paths::RUNTIME_OPERATION,
        "runtimeOperations.retrieve",
        PERM_RUNTIME_READ,
    ),
];

#[must_use]
pub fn app_route_manifest() -> HttpRouteManifest {
    HttpRouteManifest::new(HTTP_ROUTES)
}

#[cfg(test)]
mod tests {
    use super::*;
    use sdkwork_web_core::RouteAuth;

    #[test]
    fn every_declared_route_is_dual_token_gated_with_its_permission() {
        let manifest = app_route_manifest();
        assert_eq!(HTTP_ROUTES.len(), manifest.routes().len());
        for route in manifest.routes() {
            assert_eq!(
                route.auth,
                RouteAuth::DualToken,
                "route {} must require dual-token auth",
                route.operation_id
            );
            assert!(
                route
                    .required_permission
                    .is_some_and(|permission| permission.starts_with("compute.")),
                "route {} must declare a compute permission",
                route.operation_id
            );
            assert!(!manifest.is_public_route("GET", route.path));
        }
    }

    #[test]
    fn every_route_is_mounted_under_the_compute_app_prefix() {
        for route in HTTP_ROUTES {
            assert!(
                route.path.starts_with("/app/v3/api/compute/"),
                "route {} must stay under /app/v3/api/compute/",
                route.operation_id
            );
        }
    }

    #[test]
    fn operation_ids_are_unique_camel_case_and_never_repeat_the_tag() {
        let mut seen = std::collections::BTreeSet::new();
        for route in HTTP_ROUTES {
            assert!(seen.insert(route.operation_id));
            assert_eq!("compute", route.tag);
            let resource_root = route.operation_id.split('.').next().unwrap_or_default();
            assert_ne!("compute", resource_root);
            assert!(!route.operation_id.contains('_'));
            assert!(!route.operation_id.contains('-'));
        }
    }

    #[test]
    fn permission_codes_match_the_iam_manifest() {
        let declared: std::collections::BTreeSet<_> = HTTP_ROUTES
            .iter()
            .filter_map(|route| route.required_permission)
            .collect();
        assert_eq!(
            std::collections::BTreeSet::from([
                PERM_INSTANCES_READ,
                PERM_INSTANCES_CREATE,
                PERM_INSTANCES_START,
                PERM_INSTANCES_STOP,
                PERM_INSTANCES_REBOOT,
                PERM_INSTANCES_TERMINATE,
                PERM_CATALOG_READ,
                PERM_RUNTIME_READ,
            ]),
            declared
        );
    }

    #[test]
    fn mutation_routes_require_an_idempotency_key_contract() {
        for route in HTTP_ROUTES {
            if route.method == HttpMethod::Post {
                assert!(route.idempotent, "{} must be idempotent", route.operation_id);
            }
        }
    }
}
