//! Atomic Compute provisioning contracts.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::{
    lifecycle_task::RuntimeOperationTask,
    model::{ComputeAllocation, ComputeInstance},
    runtime_provider::{
        RuntimeInstanceSpec, RuntimeOperation, RuntimeOperationContext, RuntimeOperationRequest,
    },
};

fn default_architecture() -> String {
    "x86_64".to_owned()
}

fn default_empty_object() -> serde_json::Value {
    serde_json::Value::Object(serde_json::Map::new())
}

/// One authorized request to reserve Compute capacity and enqueue a provider create operation.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ComputeProvisionRequest {
    pub tenant_id: String,
    pub subject_id: String,
    #[serde(default)]
    pub project_id: Option<String>,
    pub correlation_id: String,
    pub task_id: String,
    pub operation_id: String,
    pub idempotency_key: String,
    pub instance_id: String,
    pub allocation_id: String,
    pub consumer_domain: String,
    pub consumer_ref: String,
    pub purpose: String,
    pub provider_type: String,
    #[serde(default)]
    pub node_id: Option<String>,
    #[serde(default)]
    pub node_kind: Option<String>,
    #[serde(default)]
    pub region: Option<String>,
    pub assurance_level: String,
    #[serde(default)]
    pub requested_target: Option<String>,
    pub vcpu: i32,
    pub memory_mb: i64,
    pub disk_mb: i64,
    pub image: String,
    #[serde(default)]
    pub offering_id: Option<String>,
    #[serde(default)]
    pub image_id: Option<String>,
    #[serde(default)]
    pub availability_zone: Option<String>,
    #[serde(default = "default_architecture")]
    pub architecture: String,
    #[serde(default)]
    pub gpu_count: i32,
    #[serde(default)]
    pub gpu_type: Option<String>,
    #[serde(default = "default_empty_object")]
    pub tags: serde_json::Value,
    #[serde(default)]
    pub command: Vec<String>,
    #[serde(default)]
    pub labels: BTreeMap<String, String>,
    pub deadline_unix_ms: i64,
    #[serde(default)]
    pub lease_expires_at: Option<String>,
}

/// Validation failure for a provisioning request or its runtime projection.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ComputeProvisioningValidationError {
    /// One identity, resource, or runtime field is invalid.
    Invalid,
}

impl ComputeProvisionRequest {
    /// Validates the request before it reaches a repository transaction.
    pub fn validate(&self) -> Result<(), ComputeProvisioningValidationError> {
        let required = [
            &self.tenant_id,
            &self.subject_id,
            &self.correlation_id,
            &self.task_id,
            &self.operation_id,
            &self.idempotency_key,
            &self.instance_id,
            &self.allocation_id,
            &self.consumer_domain,
            &self.consumer_ref,
            &self.purpose,
            &self.provider_type,
            &self.assurance_level,
            &self.image,
        ];
        if required.iter().any(|value| invalid_identifier(value))
            || self.project_id.as_deref().is_some_and(invalid_identifier)
            || self.node_id.as_deref().is_some_and(invalid_identifier)
            || self.node_kind.as_deref().is_some_and(invalid_identifier)
            || self.region.as_deref().is_some_and(invalid_identifier)
            || self
                .offering_id
                .as_deref()
                .is_some_and(invalid_short_identifier)
            || self.image_id.as_deref().is_some_and(invalid_short_identifier)
            || self
                .availability_zone
                .as_deref()
                .is_some_and(invalid_short_identifier)
            || !matches!(self.architecture.as_str(), "x86_64" | "arm64")
            || !(0..=8).contains(&self.gpu_count)
            || (self.gpu_count > 0)
                && !self
                    .gpu_type
                    .as_deref()
                    .is_some_and(|value| valid_short_text(value, 64))
            || self.gpu_count == 0
                && self.gpu_type.as_deref().is_some_and(|value| !valid_short_text(value, 64))
            || !self.tags.is_object()
            || !matches!(
                self.purpose.as_str(),
                "sandbox" | "agent_runtime" | "webserver" | "custom"
            )
            || !matches!(
                self.consumer_domain.as_str(),
                "agents" | "sandbox" | "webserver" | "custom"
            )
            || self.vcpu <= 0
            || self.memory_mb < 256
            || self.disk_mb < 1024
            || self.deadline_unix_ms <= 0
            || self.labels.len() > 64
            || self.command.len() > 128
        {
            return Err(ComputeProvisioningValidationError::Invalid);
        }
        Ok(())
    }

    /// Converts the reservation into the Compute runtime Create request.
    pub fn runtime_request(
        &self,
        node_id: &str,
    ) -> Result<RuntimeOperationRequest, ComputeProvisioningValidationError> {
        let cpu_millis = u32::try_from(
            self.vcpu
                .checked_mul(1000)
                .ok_or(ComputeProvisioningValidationError::Invalid)?,
        )
        .map_err(|_| ComputeProvisioningValidationError::Invalid)?;
        let memory_bytes = u64::try_from(self.memory_mb)
            .map_err(|_| ComputeProvisioningValidationError::Invalid)?
            .checked_mul(1_048_576)
            .ok_or(ComputeProvisioningValidationError::Invalid)?;
        let disk_bytes = if self.provider_type == "docker" {
            None
        } else {
            Some(
                u64::try_from(self.disk_mb)
                    .map_err(|_| ComputeProvisioningValidationError::Invalid)?
                    .checked_mul(1_048_576)
                    .ok_or(ComputeProvisioningValidationError::Invalid)?,
            )
        };
        let request = RuntimeOperationRequest {
            provider_type: self.provider_type.clone(),
            node_id: node_id.to_owned(),
            context: RuntimeOperationContext {
                tenant_id: self.tenant_id.clone(),
                subject_id: self.subject_id.clone(),
                project_id: self.project_id.clone(),
                correlation_id: self.correlation_id.clone(),
                task_id: self.task_id.clone(),
                operation_id: self.operation_id.clone(),
                idempotency_key: self.idempotency_key.clone(),
                fencing_generation: 0,
                deadline_unix_ms: self.deadline_unix_ms,
            },
            instance_id: self.instance_id.clone(),
            provider_instance_id: None,
            operation: RuntimeOperation::Create(RuntimeInstanceSpec {
                image: self.image.clone(),
                command: self.command.clone(),
                cpu_millis,
                memory_bytes,
                disk_bytes,
                labels: self.labels.clone(),
            }),
        };
        crate::runtime_provider::validate_runtime_operation_request(&request)
            .map_err(|_| ComputeProvisioningValidationError::Invalid)?;
        Ok(request)
    }
}

/// The three Compute-owned records created by one atomic provisioning request.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ComputeProvisionedResources {
    pub instance: ComputeInstance,
    pub allocation: ComputeAllocation,
    pub runtime_task: RuntimeOperationTask,
}

fn invalid_identifier(value: &str) -> bool {
    value.trim().is_empty()
        || value.len() > 256
        || value.bytes().any(|byte| byte.is_ascii_control())
}

fn invalid_short_identifier(value: &str) -> bool {
    value.trim().is_empty()
        || value.len() > 128
        || value.bytes().any(|byte| byte.is_ascii_control())
}

fn valid_short_text(value: &str, max_len: usize) -> bool {
    let trimmed = value.trim();
    !trimmed.is_empty()
        && trimmed.len() <= max_len
        && !trimmed.bytes().any(|byte| byte.is_ascii_control())
}
