//! Cloud-style compute allocation, catalog, and lifecycle contracts.
//!
//! These types project the AWS-style tenant workflow (RunInstances,
//! DescribeInstances, Start/Stop/Reboot/Terminate, DescribeInstanceTypes,
//! DescribeImages) onto the Compute-owned durable task and provider execution
//! boundary. They stay independent of `sdkwork-vm` transport details and of
//! the commercial order/payment modules.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::{
    lifecycle_task::RuntimeOperationTask,
    model::{ComputeAllocation, ComputeInstance},
};

/// Default absolute deadline applied to a cloud API command when omitted.
pub const DEFAULT_OPERATION_DEADLINE_MS: i64 = 300_000;

/// Validated cloud-facing launch request for one tenant-owned instance.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RunInstanceRequest {
    /// Tenant resolved by the authenticated boundary.
    pub tenant_id: String,
    /// Verified caller subject that owns the launched instance.
    pub subject_id: String,
    /// Optional project scope resolved by the authoritative boundary.
    #[serde(default)]
    pub project_id: Option<String>,
    /// Client-supplied idempotency token for safe launch retries.
    pub idempotency_key: String,
    /// Compute instance type / offering identifier.
    pub instance_type_id: String,
    /// Compute image catalog identifier.
    pub image_id: String,
    /// Optional availability zone filter.
    #[serde(default)]
    pub availability_zone: Option<String>,
    /// Optional explicit node selection used by internal orchestrators.
    #[serde(default)]
    pub node_id: Option<String>,
    /// Product purpose. Defaults to `custom`.
    #[serde(default)]
    pub purpose: Option<String>,
    /// Consumer domain. Defaults to `custom`.
    #[serde(default)]
    pub consumer_domain: Option<String>,
    /// Consumer reference. Defaults to the resolved instance identity.
    #[serde(default)]
    pub consumer_ref: Option<String>,
    /// Requested execution target. Defaults to `in_process`.
    #[serde(default)]
    pub requested_target: Option<String>,
    /// Optional process command passed to the runtime provider.
    #[serde(default)]
    pub command: Vec<String>,
    /// Optional bounded non-secret labels.
    #[serde(default)]
    pub labels: BTreeMap<String, String>,
    /// Optional non-secret resource tags.
    #[serde(default)]
    pub tags: serde_json::Value,
    /// Optional lease expiry.
    #[serde(default)]
    pub lease_expires_at: Option<String>,
    /// Optional absolute operation deadline in Unix milliseconds.
    #[serde(default)]
    pub deadline_unix_ms: Option<i64>,
}

impl RunInstanceRequest {
    /// Validates identity and launch inputs before resolving catalog records.
    pub fn validate(&self) -> bool {
        !self.tenant_id.trim().is_empty()
            && self.tenant_id.len() <= 128
            && valid_identity(&self.subject_id, 128)
            && self
                .project_id
                .as_deref()
                .is_none_or(|value| valid_identity(value, 256))
            && valid_identity(&self.idempotency_key, 256)
            && valid_identity(&self.instance_type_id, 128)
            && valid_identity(&self.image_id, 128)
            && self
                .availability_zone
                .as_deref()
                .is_none_or(|value| valid_identity(value, 64))
            && self
                .node_id
                .as_deref()
                .is_none_or(|value| valid_identity(value, 128))
            && self
                .purpose
                .as_deref()
                .is_none_or(|value| matches!(value, "sandbox" | "agent_runtime" | "webserver" | "custom"))
            && self.consumer_domain.as_deref().is_none_or(|value| {
                matches!(value, "agents" | "sandbox" | "webserver" | "custom")
            })
            && self
                .consumer_ref
                .as_deref()
                .is_none_or(|value| valid_identity(value, 128))
            && self
                .requested_target
                .as_deref()
                .is_none_or(|value| matches!(value, "in_process" | "cloud" | "host"))
            && self.command.len() <= 128
            && self.labels.len() <= 64
            && self.tags.is_object()
            && self
                .lease_expires_at
                .as_deref()
                .is_none_or(|value| valid_identity(value, 64))
    }
}

/// One atomic launch result: instance, allocation, and durable Create task.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RunInstanceResult {
    pub instance: ComputeInstance,
    pub allocation: ComputeAllocation,
    pub runtime_task: RuntimeOperationTask,
}

/// Cloud lifecycle action on one instance.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InstanceLifecycleAction {
    Start,
    Stop,
    Reboot,
    Terminate,
}

impl InstanceLifecycleAction {
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Start => "start",
            Self::Stop => "stop",
            Self::Reboot => "reboot",
            Self::Terminate => "terminate",
        }
    }
}

/// One idempotent lifecycle command for a tenant-owned instance.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InstanceLifecycleRequest {
    pub tenant_id: String,
    pub subject_id: String,
    #[serde(default)]
    pub project_id: Option<String>,
    pub instance_id: String,
    pub action: InstanceLifecycleAction,
    pub idempotency_key: String,
    #[serde(default)]
    pub deadline_unix_ms: Option<i64>,
}

impl InstanceLifecycleRequest {
    pub fn validate(&self) -> bool {
        !self.tenant_id.trim().is_empty()
            && self.tenant_id.len() <= 128
            && valid_identity(&self.subject_id, 128)
            && self
                .project_id
                .as_deref()
                .is_none_or(|value| valid_identity(value, 256))
            && valid_identity(&self.instance_id, 128)
            && valid_identity(&self.idempotency_key, 256)
    }
}

/// Result of one accepted lifecycle command.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct InstanceLifecycleResult {
    pub instance: ComputeInstance,
    pub runtime_task: RuntimeOperationTask,
}

/// Atomic repository reservation of an instance lifecycle command.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct InstanceOperationReservation {
    pub tenant_id: String,
    pub instance_id: String,
    pub expected_version: i64,
    pub expected_state: String,
    pub next_state: String,
    pub state_reason: String,
    pub request: crate::runtime_provider::RuntimeOperationRequest,
}

/// Paginated tenant-scoped instance list query.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ListInstancesFilter {
    pub owner: Option<String>,
    pub state: Option<String>,
    pub availability_zone: Option<String>,
    pub instance_type_id: Option<String>,
    pub limit: i64,
    pub offset: i64,
}

/// Paginated catalog filter for offerings, images, and resource pools.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CatalogFilter {
    pub status: Option<String>,
    pub provider_type: Option<String>,
    pub architecture: Option<String>,
    pub virtualization_type: Option<String>,
    pub limit: i64,
    pub offset: i64,
}

impl CatalogFilter {
    pub fn validate(&self) -> bool {
        (1..=200).contains(&self.limit)
            && self.offset >= 0
            && self
                .status
                .as_deref()
                .is_none_or(|value| valid_identity(value, 64))
            && self
                .provider_type
                .as_deref()
                .is_none_or(|value| valid_identity(value, 64))
            && self
                .architecture
                .as_deref()
                .is_none_or(|value| matches!(value, "x86_64" | "arm64"))
            && self
                .virtualization_type
                .as_deref()
                .is_none_or(|value| {
                    matches!(
                        value,
                        "container" | "micro_vm" | "kvm" | "bare_metal" | "serverless"
                    )
                })
    }
}

/// Stable server-generated identities for one idempotent cloud launch.
///
/// The values are derived from `(tenant_id, idempotency_key)` with a
/// deterministic 128-bit hash so replaying the same launch token resolves the
/// exact same operation identity without a client-supplied instance ID.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DeterministicResourceIds {
    pub instance_id: String,
    pub allocation_id: String,
    pub task_id: String,
    pub operation_id: String,
}

#[must_use]
pub fn deterministic_resource_ids(tenant_id: &str, idempotency_key: &str) -> DeterministicResourceIds {
    let mut first = 0xcbf2_9ce4_8422_2325_u64;
    let mut second = 0x8422_2325_cbf2_9ce4_u64;
    for byte in tenant_id.as_bytes().iter().chain([0_u8].iter()).chain(idempotency_key.as_bytes()) {
        first ^= u64::from(*byte);
        first = first.wrapping_mul(0x0000_0100_0000_01b3);
        second ^= u64::from(*byte).rotate_left(1);
        second = second.wrapping_mul(0x0000_0100_0000_01b3).rotate_left(5);
    }
    let suffix = format!("{first:016x}{second:016x}");
    DeterministicResourceIds {
        instance_id: format!("inst_{suffix}"),
        allocation_id: format!("alloc_{suffix}"),
        task_id: format!("task_{suffix}"),
        operation_id: format!("op_{suffix}"),
    }
}

/// Returns the current time as Unix milliseconds.
#[must_use]
pub fn unix_time_millis() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .ok()
        .and_then(|duration| i64::try_from(duration.as_millis()).ok())
        .unwrap_or(i64::MAX)
}

fn valid_identity(value: &str, max_len: usize) -> bool {
    let trimmed = value.trim();
    !trimmed.is_empty()
        && value.len() <= max_len
        && !value.bytes().any(|byte| byte.is_ascii_control())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deterministic_ids_are_stable_and_tenant_scoped() {
        let first = deterministic_resource_ids("tenant-1", "launch-1");
        let replay = deterministic_resource_ids("tenant-1", "launch-1");
        let other_tenant = deterministic_resource_ids("tenant-2", "launch-1");
        let other_key = deterministic_resource_ids("tenant-1", "launch-2");
        assert_eq!(first, replay);
        assert_ne!(first.instance_id, other_tenant.instance_id);
        assert_ne!(first.instance_id, other_key.instance_id);
        assert!(first.instance_id.len() <= 128);
        assert!(first.operation_id.len() <= 256);
    }
}
