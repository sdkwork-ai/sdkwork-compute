//! Domain types for the compute lease and on-demand allocation domain.
//! Enum values mirror the PostgreSQL CHECK constraints in the baseline DDL.

use serde::{Deserialize, Serialize};

// ---------- Node ----------

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ComputeNode {
    pub tenant_id: String,
    pub node_id: String,
    #[serde(default)]
    pub display_name: Option<String>,
    pub node_kind: String,
    pub dispatch_endpoint: String,
    #[serde(default)]
    pub region: Option<String>,
    #[serde(default)]
    pub availability_zone: Option<String>,
    #[serde(default = "default_architecture")]
    pub architecture: String,
    #[serde(default)]
    pub pool_id: Option<String>,
    #[serde(default)]
    pub gpu_count: i32,
    #[serde(default)]
    pub gpu_type: Option<String>,
    #[serde(default)]
    pub assurance_capabilities: Vec<String>,
    #[serde(default)]
    pub capacity_vcpu: i32,
    #[serde(default)]
    pub capacity_memory_mb: i64,
    #[serde(default)]
    pub capacity_disk_mb: i64,
    #[serde(default = "default_max_units")]
    pub max_units: i32,
    pub status: String,
    #[serde(default)]
    pub last_heartbeat_at: Option<String>,
    #[serde(default)]
    pub health_state: Option<String>,
    #[serde(default)]
    pub metadata: serde_json::Value,
    pub version: i64,
    pub created_at: String,
    pub updated_at: String,
    #[serde(default)]
    pub deleted_at: Option<String>,
}

fn default_max_units() -> i32 {
    1
}

fn default_architecture() -> String {
    "x86_64".to_owned()
}

fn default_cpu_family() -> String {
    "standard".to_owned()
}

fn default_virtualization_type() -> String {
    "container".to_owned()
}

fn default_provider_type() -> String {
    "docker".to_owned()
}

fn default_node_kind() -> String {
    "docker".to_owned()
}

fn default_os_type() -> String {
    "linux".to_owned()
}

fn default_empty_object() -> serde_json::Value {
    serde_json::Value::Object(serde_json::Map::new())
}

impl ComputeNode {
    pub fn is_scheduler_eligible(&self) -> bool {
        self.deleted_at.is_none() && self.status == "active"
    }
}

// ---------- Offering ----------

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ComputeOffering {
    pub tenant_id: String,
    pub offering_id: String,
    #[serde(default)]
    pub display_name: Option<String>,
    pub vcpu: i32,
    pub memory_mb: i64,
    pub disk_mb: i64,
    pub assurance_level: String,
    pub unit_basis: String,
    #[serde(default = "default_cpu_family")]
    pub family: String,
    #[serde(default = "default_architecture")]
    pub architecture: String,
    #[serde(default = "default_virtualization_type")]
    pub virtualization_type: String,
    #[serde(default = "default_provider_type")]
    pub provider_type: String,
    #[serde(default = "default_node_kind")]
    pub node_kind: String,
    #[serde(default)]
    pub gpu_count: i32,
    #[serde(default)]
    pub gpu_type: Option<String>,
    #[serde(default)]
    pub network_performance: Option<String>,
    #[serde(default)]
    pub elastic_scaling_supported: bool,
    #[serde(default)]
    pub serverless_supported: bool,
    pub status: String,
    pub version: i64,
    pub created_at: String,
    pub updated_at: String,
    #[serde(default)]
    pub deleted_at: Option<String>,
}

impl ComputeOffering {
    #[must_use]
    pub fn is_active(&self) -> bool {
        self.deleted_at.is_none() && self.status == "active"
    }
}

/// Tenant-wide or project-scoped aggregate resource limits.
///
/// A missing policy means that this scope has no configured limit. Project
/// policies add a narrower cap while tenant policies continue to apply.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ComputeResourceQuota {
    pub tenant_id: String,
    #[serde(default)]
    pub project_id: Option<String>,
    pub max_instances: i64,
    pub max_vcpu: i64,
    pub max_memory_mb: i64,
    pub max_disk_mb: i64,
    #[serde(default)]
    pub max_gpu_count: i64,
}

impl ComputeResourceQuota {
    pub fn validate(&self) -> bool {
        !self.tenant_id.trim().is_empty()
            && self.tenant_id.len() <= 128
            && !self.tenant_id.bytes().any(|byte| byte.is_ascii_control())
            && self.project_id.as_deref().is_none_or(|project_id| {
                !project_id.trim().is_empty()
                    && project_id.len() <= 256
                    && !project_id.bytes().any(|byte| byte.is_ascii_control())
            })
            && self.max_instances >= 0
            && self.max_vcpu >= 0
            && self.max_memory_mb >= 0
            && self.max_disk_mb >= 0
            && self.max_gpu_count >= 0
    }
}

// ---------- Instance ----------

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ComputeInstance {
    pub tenant_id: String,
    pub instance_id: String,
    pub owned_by: String,
    pub purpose: String,
    #[serde(default)]
    pub offering_id: Option<String>,
    #[serde(default)]
    pub node_id: Option<String>,
    #[serde(default)]
    pub project_id: Option<String>,
    #[serde(default)]
    pub availability_zone: Option<String>,
    #[serde(default = "default_architecture")]
    pub architecture: String,
    #[serde(default)]
    pub image_id: Option<String>,
    #[serde(default)]
    pub provider_instance_id: Option<String>,
    #[serde(default = "default_provider_type")]
    pub provider_type: String,
    pub vcpu: i32,
    pub memory_mb: i64,
    pub disk_mb: i64,
    #[serde(default)]
    pub gpu_count: i32,
    #[serde(default)]
    pub gpu_type: Option<String>,
    pub assurance_level: String,
    pub state: String,
    #[serde(default)]
    pub state_reason: Option<String>,
    #[serde(default)]
    pub termination_protection: bool,
    #[serde(default = "default_empty_object")]
    pub tags: serde_json::Value,
    #[serde(default)]
    pub expires_at: Option<String>,
    #[serde(default)]
    pub renewed_until: Option<String>,
    #[serde(default)]
    pub launched_at: Option<String>,
    #[serde(default)]
    pub stopped_at: Option<String>,
    #[serde(default)]
    pub terminated_at: Option<String>,
    #[serde(default)]
    pub endpoints: Vec<serde_json::Value>,
    #[serde(default)]
    pub metrics: serde_json::Value,
    #[serde(default)]
    pub workspace_ref: Option<String>,
    #[serde(default)]
    pub last_failure: Option<String>,
    pub version: i64,
    pub created_at: String,
    pub updated_at: String,
    #[serde(default)]
    pub deleted_at: Option<String>,
}

impl ComputeInstance {
    #[must_use]
    pub fn is_active(&self) -> bool {
        self.deleted_at.is_none() && self.state == vocabulary::INSTANCE_STATE_RUNNING
    }

    #[must_use]
    pub fn can_start(&self) -> bool {
        self.deleted_at.is_none() && self.state == vocabulary::INSTANCE_STATE_STOPPED
    }

    #[must_use]
    pub fn can_stop(&self) -> bool {
        self.deleted_at.is_none() && self.state == vocabulary::INSTANCE_STATE_RUNNING
    }

    #[must_use]
    pub fn can_reboot(&self) -> bool {
        self.deleted_at.is_none() && self.state == vocabulary::INSTANCE_STATE_RUNNING
    }

    #[must_use]
    pub fn can_terminate(&self) -> bool {
        self.deleted_at.is_none()
            && matches!(
                self.state.as_str(),
                vocabulary::INSTANCE_STATE_PENDING
                    | vocabulary::INSTANCE_STATE_RUNNING
                    | vocabulary::INSTANCE_STATE_STOPPING
                    | vocabulary::INSTANCE_STATE_STOPPED
                    | vocabulary::INSTANCE_STATE_FAILED
            )
    }
}

/// Tenant-scoped logical capacity boundary for one provider family/region/zone.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ComputeResourcePool {
    pub tenant_id: String,
    pub pool_id: String,
    #[serde(default)]
    pub display_name: Option<String>,
    pub pool_kind: String,
    pub provider_type: String,
    pub region: String,
    #[serde(default)]
    pub availability_zone: Option<String>,
    pub status: String,
    #[serde(default = "default_empty_object")]
    pub metadata: serde_json::Value,
    pub version: i64,
    pub created_at: String,
    pub updated_at: String,
    #[serde(default)]
    pub deleted_at: Option<String>,
}

impl ComputeResourcePool {
    #[must_use]
    pub fn is_active(&self) -> bool {
        self.deleted_at.is_none() && self.status == "active"
    }
}

/// Immutable provider image catalog entry (AWS AMI equivalent).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ComputeImage {
    pub tenant_id: String,
    pub image_id: String,
    #[serde(default)]
    pub display_name: Option<String>,
    pub image_reference: String,
    pub provider_type: String,
    #[serde(default = "default_architecture")]
    pub architecture: String,
    #[serde(default = "default_os_type")]
    pub os_type: String,
    #[serde(default)]
    pub description: Option<String>,
    pub status: String,
    #[serde(default = "default_empty_object")]
    pub metadata: serde_json::Value,
    pub version: i64,
    pub created_at: String,
    pub updated_at: String,
    #[serde(default)]
    pub deleted_at: Option<String>,
}

impl ComputeImage {
    #[must_use]
    pub fn is_active(&self) -> bool {
        self.deleted_at.is_none() && self.status == "active"
    }
}

// ---------- Allocation ----------

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ComputeAllocation {
    pub tenant_id: String,
    pub allocation_id: String,
    pub consumer_domain: String,
    pub consumer_ref: String,
    #[serde(default)]
    pub instance_id: Option<String>,
    #[serde(default)]
    pub node_id: Option<String>,
    #[serde(default)]
    pub requested_target: Option<String>,
    pub effective_target: String,
    pub allocation_state: String,
    #[serde(default)]
    pub lease_owner: Option<String>,
    #[serde(default)]
    pub lease_expires_at: Option<String>,
    #[serde(default)]
    pub fencing_generation: i64,
    pub is_current: bool,
    pub version: i64,
    pub created_at: String,
    pub updated_at: String,
}

impl ComputeAllocation {
    pub fn occupies_capacity(&self) -> bool {
        matches!(
            self.allocation_state.as_str(),
            "requested" | "allocating" | "ready" | "active"
        )
    }

    pub fn is_expired(&self, as_of: &str) -> bool {
        self.occupies_capacity()
            && self
                .lease_expires_at
                .as_deref()
                .is_some_and(|expires| expires < as_of)
    }
}

// ---------- Vocabulary re-exports (compile-time constants for consumers) ----------

pub mod vocabulary {
    pub const NODE_KIND_DOCKER: &str = "docker";
    pub const NODE_KIND_MICRO_VM_POOL: &str = "micro_vm_pool";
    pub const NODE_KIND_BARE_METAL: &str = "bare_metal";
    pub const NODE_KIND_CLOUD_POOL: &str = "cloud_pool";

    pub const NODE_STATUS_REGISTERING: &str = "registering";
    pub const NODE_STATUS_ACTIVE: &str = "active";
    pub const NODE_STATUS_DRAINING: &str = "draining";
    pub const NODE_STATUS_DISABLED: &str = "disabled";

    pub const INSTANCE_STATE_PENDING: &str = "pending";
    pub const INSTANCE_STATE_RUNNING: &str = "running";
    pub const INSTANCE_STATE_STOPPING: &str = "stopping";
    pub const INSTANCE_STATE_STOPPED: &str = "stopped";
    pub const INSTANCE_STATE_SHUTTING_DOWN: &str = "shutting_down";
    pub const INSTANCE_STATE_TERMINATED: &str = "terminated";
    pub const INSTANCE_STATE_FAILED: &str = "failed";

    pub const ARCHITECTURE_X86_64: &str = "x86_64";
    pub const ARCHITECTURE_ARM64: &str = "arm64";

    pub const VIRTUALIZATION_CONTAINER: &str = "container";
    pub const VIRTUALIZATION_MICRO_VM: &str = "micro_vm";
    pub const VIRTUALIZATION_KVM: &str = "kvm";
    pub const VIRTUALIZATION_BARE_METAL: &str = "bare_metal";
    pub const VIRTUALIZATION_SERVERLESS: &str = "serverless";

    pub const ALLOCATION_STATE_REQUESTED: &str = "requested";
    pub const ALLOCATION_STATE_ALLOCATING: &str = "allocating";
    pub const ALLOCATION_STATE_READY: &str = "ready";
    pub const ALLOCATION_STATE_ACTIVE: &str = "active";
    pub const ALLOCATION_STATE_RELEASING: &str = "releasing";
    pub const ALLOCATION_STATE_RELEASED: &str = "released";
    pub const ALLOCATION_STATE_FAILED: &str = "failed";
    pub const ALLOCATION_STATE_EXPIRED: &str = "expired";

    pub const TARGET_IN_PROCESS: &str = "in_process";
    pub const TARGET_CLOUD: &str = "cloud";
    pub const TARGET_HOST: &str = "host";
}
