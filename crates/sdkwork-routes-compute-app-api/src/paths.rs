//! Canonical route paths for the Compute app-api cloud resource surface
//! (`API_SPEC.md` sections 7 and 14).
//!
//! The surface is locked to the `/app/v3/api` prefix with the module's
//! application-code segment (`/app/v3/api/compute/*`). Static URL segments
//! use `lower_snake_case`.

/// `GET` / `POST` on the caller's compute instances.
pub const INSTANCES: &str = "/app/v3/api/compute/instances";
/// `GET` on one caller-owned compute instance.
pub const INSTANCE: &str = "/app/v3/api/compute/instances/{instanceId}";
/// `POST` lifecycle commands on one caller-owned compute instance.
pub const INSTANCE_START: &str = "/app/v3/api/compute/instances/{instanceId}/start";
/// `POST` lifecycle commands on one caller-owned compute instance.
pub const INSTANCE_STOP: &str = "/app/v3/api/compute/instances/{instanceId}/stop";
/// `POST` lifecycle commands on one caller-owned compute instance.
pub const INSTANCE_REBOOT: &str = "/app/v3/api/compute/instances/{instanceId}/reboot";
/// `POST` lifecycle commands on one caller-owned compute instance.
pub const INSTANCE_TERMINATE: &str = "/app/v3/api/compute/instances/{instanceId}/terminate";
/// `GET` on the tenant instance type catalog.
pub const INSTANCE_TYPES: &str = "/app/v3/api/compute/instance_types";
/// `GET` on one tenant instance type.
pub const INSTANCE_TYPE: &str = "/app/v3/api/compute/instance_types/{instanceTypeId}";
/// `GET` on the tenant image catalog.
pub const IMAGES: &str = "/app/v3/api/compute/images";
/// `GET` on one tenant image.
pub const IMAGE: &str = "/app/v3/api/compute/images/{imageId}";
/// `GET` on the tenant resource pool catalog.
pub const RESOURCE_POOLS: &str = "/app/v3/api/compute/resource_pools";
/// `GET` on one tenant resource pool.
pub const RESOURCE_POOL: &str = "/app/v3/api/compute/resource_pools/{poolId}";
/// `GET` on one caller-owned durable runtime operation.
pub const RUNTIME_OPERATION: &str = "/app/v3/api/compute/runtime_operations/{operationId}";
