//! Compute service: high-level operations over the compute domain.

use std::sync::Arc;

use crate::cloud::{
    deterministic_resource_ids, InstanceLifecycleAction, InstanceLifecycleRequest,
    InstanceLifecycleResult, InstanceOperationReservation, ListInstancesFilter, RunInstanceRequest,
    RunInstanceResult, DEFAULT_OPERATION_DEADLINE_MS,
};
use crate::error::ComputeRepositoryError;
use crate::lifecycle_task::{
    RuntimeOperationTask, RuntimeOperationTaskState, RuntimeWorkloadAuthorizationRequest,
};
use crate::model::{
    ComputeAllocation, ComputeImage, ComputeInstance, ComputeNode, ComputeOffering,
    ComputeResourcePool, ComputeResourceQuota,
};
use crate::provisioning::{ComputeProvisionRequest, ComputeProvisionedResources};
use crate::repository::ComputeRepository;
use crate::runtime_provider::{
    validate_runtime_operation_request, RuntimeOperation, RuntimeOperationContext,
    RuntimeOperationOutcome, RuntimeOperationRequest,
};

use crate::cloud::CatalogFilter;

/// High-level compute service operating over a [`ComputeRepository`] port.
/// Test/lightweight deployments inject [`InMemoryComputeRepository`];
/// production injects the sqlx-backed implementation — the service logic is
/// repository-agnostic (sandbox-module pattern: `Arc<dyn Trait>`).
///
/// Methods are async because the production port is async (sqlx); the
/// in-memory implementation completes immediately.
pub struct ComputeService {
    repo: Arc<dyn ComputeRepository>,
}

impl ComputeService {
    pub fn new(repo: Arc<dyn ComputeRepository>) -> Self {
        Self { repo }
    }

    pub async fn register_node(&self, node: ComputeNode) -> Result<(), ComputeRepositoryError> {
        self.repo.upsert_node(node).await
    }

    pub async fn get_node(
        &self,
        tenant_id: &str,
        node_id: &str,
    ) -> Result<Option<ComputeNode>, ComputeRepositoryError> {
        self.repo.get_node(tenant_id, node_id).await
    }

    pub async fn list_eligible_nodes(
        &self,
        tenant_id: &str,
        node_kind: Option<&str>,
    ) -> Result<Vec<ComputeNode>, ComputeRepositoryError> {
        self.repo.list_eligible_nodes(tenant_id, node_kind).await
    }

    pub async fn create_instance(
        &self,
        instance: ComputeInstance,
    ) -> Result<(), ComputeRepositoryError> {
        self.repo.upsert_instance(instance).await
    }

    /// Atomically selects capacity, reserves an instance/allocation, and queues
    /// the Compute-owned provider Create operation.
    pub async fn provision(
        &self,
        request: ComputeProvisionRequest,
    ) -> Result<ComputeProvisionedResources, ComputeRepositoryError> {
        request
            .validate()
            .map_err(|_| ComputeRepositoryError::InvalidRuntimeOperation)?;
        self.repo.provision(request).await
    }

    /// Configures tenant-wide or project-scoped resource limits.
    pub async fn configure_resource_quota(
        &self,
        quota: ComputeResourceQuota,
    ) -> Result<(), ComputeRepositoryError> {
        if !quota.validate() {
            return Err(ComputeRepositoryError::InvalidResourceQuota);
        }
        self.repo.upsert_resource_quota(quota).await
    }

    /// Registers or updates a tenant-scoped immutable image catalog entry.
    pub async fn register_image(
        &self,
        image: ComputeImage,
    ) -> Result<(), ComputeRepositoryError> {
        validate_image(&image)?;
        self.repo.upsert_image(image).await
    }

    /// Reads one tenant-scoped image.
    pub async fn get_image(
        &self,
        tenant_id: &str,
        image_id: &str,
    ) -> Result<Option<ComputeImage>, ComputeRepositoryError> {
        self.repo.get_image(tenant_id, image_id).await
    }

    /// Lists tenant-scoped images with bounded pagination.
    pub async fn list_images(
        &self,
        tenant_id: &str,
        filter: &CatalogFilter,
    ) -> Result<(Vec<ComputeImage>, i64), ComputeRepositoryError> {
        if !filter.validate() {
            return Err(ComputeRepositoryError::InvalidImage);
        }
        self.repo.list_images(tenant_id, filter).await
    }

    /// Registers or updates a tenant-scoped logical resource pool.
    pub async fn register_resource_pool(
        &self,
        pool: ComputeResourcePool,
    ) -> Result<(), ComputeRepositoryError> {
        validate_pool(&pool)?;
        self.repo.upsert_resource_pool(pool).await
    }

    /// Reads one tenant-scoped resource pool.
    pub async fn get_resource_pool(
        &self,
        tenant_id: &str,
        pool_id: &str,
    ) -> Result<Option<ComputeResourcePool>, ComputeRepositoryError> {
        self.repo.get_resource_pool(tenant_id, pool_id).await
    }

    /// Lists tenant-scoped resource pools with bounded pagination.
    pub async fn list_resource_pools(
        &self,
        tenant_id: &str,
        filter: &CatalogFilter,
    ) -> Result<(Vec<ComputeResourcePool>, i64), ComputeRepositoryError> {
        if !filter.validate() {
            return Err(ComputeRepositoryError::InvalidResourcePool);
        }
        self.repo.list_resource_pools(tenant_id, filter).await
    }

    /// Registers or updates one instance type / offering catalog entry.
    pub async fn register_offering(
        &self,
        offering: ComputeOffering,
    ) -> Result<(), ComputeRepositoryError> {
        validate_offering(&offering)?;
        self.repo.upsert_offering(offering).await
    }

    /// Reads one tenant-scoped instance type / offering.
    pub async fn get_offering(
        &self,
        tenant_id: &str,
        offering_id: &str,
    ) -> Result<Option<ComputeOffering>, ComputeRepositoryError> {
        self.repo.get_offering(tenant_id, offering_id).await
    }

    /// Lists tenant-scoped instance types / offerings with bounded pagination.
    pub async fn list_offerings(
        &self,
        tenant_id: &str,
        filter: &CatalogFilter,
    ) -> Result<(Vec<ComputeOffering>, i64), ComputeRepositoryError> {
        if !filter.validate() {
            return Err(ComputeRepositoryError::InvalidRuntimeOperation);
        }
        self.repo.list_offerings(tenant_id, filter).await
    }

    /// Lists tenant-scoped instances with bounded pagination and filters.
    pub async fn list_instances(
        &self,
        tenant_id: &str,
        filter: &ListInstancesFilter,
    ) -> Result<(Vec<ComputeInstance>, i64), ComputeRepositoryError> {
        if filter.limit <= 0
            || filter.limit > 200
            || filter.offset < 0
            || filter.owner.as_deref().is_some_and(|value| value.trim().is_empty())
        {
            return Err(ComputeRepositoryError::InvalidRuntimeOperation);
        }
        self.repo.list_instances(tenant_id, filter).await
    }

    /// Launches one instance from the tenant catalog: resolves the image and
    /// instance type, atomically reserves capacity and quota, persists the
    /// instance/allocation, and enqueues the durable provider Create task.
    pub async fn run_instance(
        &self,
        request: RunInstanceRequest,
    ) -> Result<RunInstanceResult, ComputeRepositoryError> {
        if !request.validate() {
            return Err(ComputeRepositoryError::InvalidRuntimeOperation);
        }
        let offering = self
            .repo
            .get_offering(&request.tenant_id, &request.instance_type_id)
            .await?
            .filter(ComputeOffering::is_active)
            .ok_or(ComputeRepositoryError::CatalogUnavailable)?;
        let image = self
            .repo
            .get_image(&request.tenant_id, &request.image_id)
            .await?
            .filter(ComputeImage::is_active)
            .ok_or(ComputeRepositoryError::CatalogUnavailable)?;
        if image.provider_type != offering.provider_type
            || image.architecture != offering.architecture
        {
            return Err(ComputeRepositoryError::CatalogUnavailable);
        }
        let deadline = request
            .deadline_unix_ms
            .unwrap_or_else(|| unix_time_millis().saturating_add(DEFAULT_OPERATION_DEADLINE_MS));
        if deadline <= unix_time_millis() {
            return Err(ComputeRepositoryError::InvalidRuntimeOperation);
        }
        let ids = deterministic_resource_ids(&request.tenant_id, &request.idempotency_key);
        // Replay the exact original launch before resolving a fresh default
        // deadline, which would otherwise make the stored Create request look
        // different for the same idempotency token.
        if let Some(existing_task) = self
            .repo
            .get_runtime_operation(&request.tenant_id, &ids.operation_id)
            .await?
        {
            let existing_instance = self
                .repo
                .get_instance(&request.tenant_id, &ids.instance_id)
                .await?
                .ok_or(ComputeRepositoryError::ProvisioningConflict)?;
            let existing_allocation = self
                .repo
                .get_allocation(&request.tenant_id, &ids.allocation_id)
                .await?
                .ok_or(ComputeRepositoryError::ProvisioningConflict)?;
            let same_launch = existing_task.request.context.tenant_id == request.tenant_id
                && existing_task.request.context.subject_id == request.subject_id
                && existing_task.request.context.project_id == request.project_id
                && existing_task.request.context.idempotency_key == request.idempotency_key
                && existing_instance.owned_by == request.subject_id
                && existing_instance.offering_id.as_deref()
                    == Some(request.instance_type_id.as_str())
                && existing_instance.image_id.as_deref() == Some(request.image_id.as_str());
            if !same_launch {
                return Err(ComputeRepositoryError::IdempotencyConflict);
            }
            return Ok(RunInstanceResult {
                instance: existing_instance,
                allocation: existing_allocation,
                runtime_task: existing_task,
            });
        }
        let consumer_ref = request
            .consumer_ref
            .clone()
            .unwrap_or_else(|| ids.instance_id.clone());
        let provision = ComputeProvisionRequest {
            tenant_id: request.tenant_id.clone(),
            subject_id: request.subject_id.clone(),
            project_id: request.project_id.clone(),
            correlation_id: ids.operation_id.clone(),
            task_id: ids.task_id.clone(),
            operation_id: ids.operation_id.clone(),
            idempotency_key: request.idempotency_key.clone(),
            instance_id: ids.instance_id.clone(),
            allocation_id: ids.allocation_id.clone(),
            consumer_domain: request
                .consumer_domain
                .clone()
                .unwrap_or_else(|| "custom".to_owned()),
            consumer_ref,
            purpose: request
                .purpose
                .clone()
                .unwrap_or_else(|| "custom".to_owned()),
            provider_type: offering.provider_type.clone(),
            node_id: request.node_id.clone(),
            node_kind: Some(offering.node_kind.clone()),
            region: None,
            assurance_level: offering.assurance_level.clone(),
            requested_target: request.requested_target.clone(),
            vcpu: offering.vcpu,
            memory_mb: offering.memory_mb,
            disk_mb: offering.disk_mb,
            image: image.image_reference.clone(),
            offering_id: Some(offering.offering_id.clone()),
            image_id: Some(image.image_id.clone()),
            availability_zone: request.availability_zone.clone(),
            architecture: offering.architecture.clone(),
            gpu_count: offering.gpu_count,
            gpu_type: offering.gpu_type.clone(),
            tags: request.tags.clone(),
            command: request.command.clone(),
            labels: request.labels.clone(),
            deadline_unix_ms: deadline,
            lease_expires_at: request.lease_expires_at.clone(),
        };
        let provisioned = self.provision(provision).await?;
        Ok(RunInstanceResult {
            instance: provisioned.instance,
            allocation: provisioned.allocation,
            runtime_task: provisioned.runtime_task,
        })
    }

    /// Executes an idempotent Start/Stop/Reboot/Terminate lifecycle command
    /// against one tenant- and owner-scoped instance.
    pub async fn execute_instance_lifecycle(
        &self,
        request: InstanceLifecycleRequest,
    ) -> Result<InstanceLifecycleResult, ComputeRepositoryError> {
        if !request.validate() {
            return Err(ComputeRepositoryError::InvalidRuntimeOperation);
        }
        let instance = self
            .repo
            .get_instance(&request.tenant_id, &request.instance_id)
            .await?
            .filter(|instance| instance.deleted_at.is_none())
            .filter(|instance| instance.owned_by == request.subject_id)
            .filter(|instance| instance.project_id == request.project_id)
            .ok_or(ComputeRepositoryError::NotFound)?;
        let deadline = request
            .deadline_unix_ms
            .unwrap_or_else(|| unix_time_millis().saturating_add(DEFAULT_OPERATION_DEADLINE_MS));
        if deadline <= unix_time_millis() {
            return Err(ComputeRepositoryError::InvalidRuntimeOperation);
        }
        let ids = deterministic_resource_ids(
            &request.tenant_id,
            &format!(
                "lifecycle:{}:{}:{}",
                request.action.as_str(),
                request.instance_id,
                request.idempotency_key
            ),
        );
        let operation = match request.action {
            InstanceLifecycleAction::Start => RuntimeOperation::Start,
            InstanceLifecycleAction::Stop => RuntimeOperation::Stop,
            InstanceLifecycleAction::Reboot => RuntimeOperation::Restart,
            InstanceLifecycleAction::Terminate => RuntimeOperation::Delete,
        };
        // Replaying the same idempotency token returns the original durable
        // task even after the instance has moved through the transition, so
        // the comparison uses immutable command identity rather than the
        // fencing generation, which advances with the instance version.
        if let Some(existing) = self
            .repo
            .get_runtime_operation(&request.tenant_id, &ids.operation_id)
            .await?
        {
            let same_command = existing.request.context.tenant_id == request.tenant_id
                && existing.request.context.subject_id == request.subject_id
                && existing.request.context.project_id == request.project_id
                && existing.request.instance_id == request.instance_id
                && existing.request.context.idempotency_key == request.idempotency_key
                && existing.request.operation == operation;
            if !same_command {
                return Err(ComputeRepositoryError::IdempotencyConflict);
            }
            return Ok(InstanceLifecycleResult {
                instance,
                runtime_task: existing,
            });
        }
        let node_id = instance
            .node_id
            .clone()
            .ok_or(ComputeRepositoryError::InvalidInstanceState)?;
        let provider_instance_id = instance.provider_instance_id.clone();
        let fencing_generation = instance
            .version
            .checked_add(1)
            .ok_or(ComputeRepositoryError::InvalidInstanceState)?;
        let runtime_request = RuntimeOperationRequest {
            provider_type: instance.provider_type.clone(),
            node_id,
            context: RuntimeOperationContext {
                tenant_id: request.tenant_id.clone(),
                subject_id: request.subject_id.clone(),
                project_id: request.project_id.clone(),
                correlation_id: ids.operation_id.clone(),
                task_id: ids.task_id.clone(),
                operation_id: ids.operation_id.clone(),
                idempotency_key: request.idempotency_key.clone(),
                fencing_generation,
                deadline_unix_ms: deadline,
            },
            instance_id: instance.instance_id.clone(),
            provider_instance_id,
            operation,
        };
        validate_runtime_operation_request(&runtime_request)
            .map_err(|_| ComputeRepositoryError::InvalidRuntimeOperation)?;
        if runtime_request.provider_instance_id.is_none()
            && !matches!(request.action, InstanceLifecycleAction::Terminate)
        {
            return Err(ComputeRepositoryError::InvalidInstanceState);
        }
        let (expected_state, next_state, state_reason) = match request.action {
            InstanceLifecycleAction::Start => {
                if !instance.can_start() {
                    return Err(ComputeRepositoryError::InvalidInstanceState);
                }
                ("stopped", "pending", "start_requested")
            }
            InstanceLifecycleAction::Stop => {
                if !instance.can_stop() {
                    return Err(ComputeRepositoryError::InvalidInstanceState);
                }
                ("running", "stopping", "stop_requested")
            }
            InstanceLifecycleAction::Reboot => {
                if !instance.can_reboot() {
                    return Err(ComputeRepositoryError::InvalidInstanceState);
                }
                ("running", "running", "reboot_requested")
            }
            InstanceLifecycleAction::Terminate => {
                if instance.termination_protection || !instance.can_terminate() {
                    return Err(ComputeRepositoryError::InvalidInstanceState);
                }
                (instance.state.as_str(), "shutting_down", "terminate_requested")
            }
        };
        let reservation = InstanceOperationReservation {
            tenant_id: request.tenant_id.clone(),
            instance_id: request.instance_id.clone(),
            expected_version: instance.version,
            expected_state: expected_state.to_owned(),
            next_state: next_state.to_owned(),
            state_reason: state_reason.to_owned(),
            request: runtime_request,
        };
        let (updated, task) = self.repo.enqueue_instance_operation(reservation).await?;
        Ok(InstanceLifecycleResult {
            instance: updated,
            runtime_task: task,
        })
    }

    /// Persists an authorized provider operation before a worker can execute it.
    /// Repeating the same operation and idempotency identity returns its current
    /// durable task state. Reusing either identity for different request content
    /// is rejected by the repository.
    ///
    /// # Errors
    ///
    /// Returns `InvalidRuntimeOperation` for malformed identity/deadline
    /// context and `IdempotencyConflict` for an operation identity conflict.
    pub async fn enqueue_runtime_operation(
        &self,
        request: RuntimeOperationRequest,
    ) -> Result<RuntimeOperationTask, ComputeRepositoryError> {
        validate_runtime_operation_request(&request)
            .map_err(|_| ComputeRepositoryError::InvalidRuntimeOperation)?;
        self.repo.enqueue_runtime_operation(request).await
    }

    /// Reads a tenant-scoped durable runtime operation.
    pub async fn get_runtime_operation(
        &self,
        tenant_id: &str,
        operation_id: &str,
    ) -> Result<Option<RuntimeOperationTask>, ComputeRepositoryError> {
        self.repo
            .get_runtime_operation(tenant_id, operation_id)
            .await
    }

    /// Resolves one Compute-owned task for an authenticated service caller.
    ///
    /// Tenant scope comes from the IAM service principal at the HTTP boundary.
    /// Both opaque resource identifiers must resolve to the same persisted task.
    pub async fn get_runtime_operation_for_task(
        &self,
        tenant_id: &str,
        task_id: &str,
        operation_id: &str,
    ) -> Result<Option<RuntimeOperationTask>, ComputeRepositoryError> {
        if tenant_id.trim().is_empty()
            || task_id.trim().is_empty()
            || operation_id.trim().is_empty()
            || tenant_id.len() > 128
            || task_id.len() > 256
            || operation_id.len() > 256
        {
            return Err(ComputeRepositoryError::InvalidRuntimeOperation);
        }
        Ok(self
            .repo
            .get_runtime_operation(tenant_id, operation_id)
            .await?
            .filter(|task| task.task_id == task_id))
    }

    /// Authorizes VM Guest execution only for a successful Create target whose
    /// same-tenant Compute instance is still active on the selected node.
    pub async fn authorize_runtime_workload(
        &self,
        tenant_id: &str,
        task_id: &str,
        operation_id: &str,
        target: &RuntimeWorkloadAuthorizationRequest,
    ) -> Result<bool, ComputeRepositoryError> {
        if !valid_runtime_identity(tenant_id)
            || !valid_runtime_identity(task_id)
            || !valid_runtime_identity(operation_id)
            || !target.is_valid()
        {
            return Err(ComputeRepositoryError::InvalidRuntimeOperation);
        }
        if target.deadline_unix_ms <= unix_time_millis() {
            return Ok(false);
        }
        let Some(task) = self
            .get_runtime_operation_for_task(tenant_id, task_id, operation_id)
            .await?
        else {
            return Ok(false);
        };
        let Some(observation) = task.observation.as_ref() else {
            return Ok(false);
        };
        if task.state != RuntimeOperationTaskState::Succeeded
            || task.tenant_id != tenant_id
            || task.task_id != task_id
            || task.operation_id != operation_id
            || task.request.context.tenant_id != tenant_id
            || task.request.context.task_id != task_id
            || task.request.context.operation_id != operation_id
            || task.request.context.subject_id != target.subject_id
            || task.request.context.project_id != target.project_id
            || !matches!(&task.request.operation, RuntimeOperation::Create(_))
            || task.request.instance_id != target.instance_id
            || task.request.node_id != target.node_id
            || task.request.provider_type != target.provider_type
            || task.request.context.fencing_generation != target.fencing_generation
            || observation.provider_instance_id.as_deref()
                != Some(target.provider_instance_id.as_str())
            || observation.fencing_generation != target.fencing_generation
            || !matches!(
                observation.outcome,
                RuntimeOperationOutcome::Applied | RuntimeOperationOutcome::AlreadyApplied
            )
        {
            return Ok(false);
        }
        let Some(instance) = self.get_instance(tenant_id, &target.instance_id).await? else {
            return Ok(false);
        };
        Ok(instance.is_active() && instance.node_id.as_deref() == Some(target.node_id.as_str()))
    }

    pub async fn get_instance(
        &self,
        tenant_id: &str,
        instance_id: &str,
    ) -> Result<Option<ComputeInstance>, ComputeRepositoryError> {
        self.repo.get_instance(tenant_id, instance_id).await
    }

    pub async fn record_allocation(
        &self,
        allocation: ComputeAllocation,
    ) -> Result<(), ComputeRepositoryError> {
        self.repo.upsert_allocation(allocation).await
    }

    pub async fn get_allocation(
        &self,
        tenant_id: &str,
        allocation_id: &str,
    ) -> Result<Option<ComputeAllocation>, ComputeRepositoryError> {
        self.repo.get_allocation(tenant_id, allocation_id).await
    }

    /// Expires live allocations whose lease lapsed before `as_of`.
    /// Tolerates per-row races (skips already-reconciled rows).
    pub async fn reconcile_expired_allocations(
        &self,
        tenant_id: &str,
        as_of: &str,
        limit: usize,
    ) -> Result<usize, ComputeRepositoryError> {
        let expired = self
            .repo
            .list_expired_allocations(tenant_id, as_of, limit)
            .await?;
        let mut reconciled = 0;
        for allocation in expired {
            if self
                .repo
                .compare_and_set_allocation_state(
                    &allocation.tenant_id,
                    &allocation.allocation_id,
                    allocation.version,
                    "expired",
                    as_of,
                )
                .await?
            {
                reconciled += 1;
            }
        }
        Ok(reconciled)
    }
}

fn valid_runtime_identity(value: &str) -> bool {
    !value.trim().is_empty()
        && value.len() <= 256
        && !value.bytes().any(|byte| byte.is_ascii_control())
}

fn validate_image(image: &ComputeImage) -> Result<(), ComputeRepositoryError> {
    let Some((repository, digest)) = image.image_reference.rsplit_once("@sha256:") else {
        return Err(ComputeRepositoryError::InvalidImage);
    };
    if image.tenant_id.trim().is_empty()
        || image.tenant_id.len() > 128
        || image.image_id.trim().is_empty()
        || image.image_id.len() > 128
        || repository.is_empty()
        || digest.len() != 64
        || !digest.bytes().all(|byte| byte.is_ascii_hexdigit())
        || !matches!(image.architecture.as_str(), "x86_64" | "arm64")
        || !matches!(image.os_type.as_str(), "linux" | "windows" | "other")
        || !matches!(image.status.as_str(), "active" | "deprecated" | "retired")
        || image.provider_type.trim().is_empty()
        || image.provider_type.len() > 64
        || !image.metadata.is_object()
    {
        return Err(ComputeRepositoryError::InvalidImage);
    }
    Ok(())
}

fn validate_pool(pool: &ComputeResourcePool) -> Result<(), ComputeRepositoryError> {
    if pool.tenant_id.trim().is_empty()
        || pool.tenant_id.len() > 128
        || pool.pool_id.trim().is_empty()
        || pool.pool_id.len() > 128
        || !matches!(
            pool.pool_kind.as_str(),
            "docker" | "micro_vm_pool" | "bare_metal" | "cloud_pool"
        )
        || !matches!(pool.status.as_str(), "active" | "draining" | "disabled")
        || pool.provider_type.trim().is_empty()
        || pool.provider_type.len() > 64
        || pool.region.trim().is_empty()
        || pool.region.len() > 64
        || pool
            .availability_zone
            .as_deref()
            .is_some_and(|zone| zone.trim().is_empty() || zone.len() > 64)
        || !pool.metadata.is_object()
    {
        return Err(ComputeRepositoryError::InvalidResourcePool);
    }
    Ok(())
}

fn validate_offering(offering: &ComputeOffering) -> Result<(), ComputeRepositoryError> {
    if offering.tenant_id.trim().is_empty()
        || offering.tenant_id.len() > 128
        || offering.offering_id.trim().is_empty()
        || offering.offering_id.len() > 128
        || !(1..=64).contains(&offering.vcpu)
        || !(256..=262_144).contains(&offering.memory_mb)
        || !(1024..=1_048_576).contains(&offering.disk_mb)
        || !matches!(
            offering.assurance_level.as_str(),
            "host_user" | "container" | "user_space_kernel" | "micro_vm" | "dedicated_vm"
        )
        || !matches!(
            offering.unit_basis.as_str(),
            "per_second" | "per_hour" | "per_day" | "per_request"
        )
        || offering.family.trim().is_empty()
        || offering.family.len() > 64
        || !matches!(offering.architecture.as_str(), "x86_64" | "arm64")
        || !matches!(
            offering.virtualization_type.as_str(),
            "container" | "micro_vm" | "kvm" | "bare_metal" | "serverless"
        )
        || !matches!(
            offering.node_kind.as_str(),
            "docker" | "micro_vm_pool" | "bare_metal" | "cloud_pool"
        )
        || offering.provider_type.trim().is_empty()
        || offering.provider_type.len() > 64
        || !(0..=8).contains(&offering.gpu_count)
        || (offering.gpu_count > 0
            && !offering
                .gpu_type
                .as_deref()
                .is_some_and(|gpu| !gpu.trim().is_empty() && gpu.len() <= 64))
        || !matches!(offering.status.as_str(), "active" | "retired")
    {
        return Err(ComputeRepositoryError::InvalidResourcePool);
    }
    Ok(())
}

fn unix_time_millis() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .ok()
        .and_then(|duration| i64::try_from(duration.as_millis()).ok())
        .unwrap_or(i64::MAX)
}

#[cfg(test)]
mod tests {
    #![allow(clippy::expect_used, clippy::unwrap_used)]

    use super::*;
    use crate::lifecycle_task::RuntimeOperationTaskState;
    use crate::repository::InMemoryComputeRepository;
    use crate::runtime_provider::{
        RuntimeObservedState, RuntimeOperationObservation, RuntimeOperationOutcome,
        RuntimeProviderError,
    };
    use crate::ComputeResourceQuota;

    fn make_node(tenant: &str, id: &str, status: &str) -> ComputeNode {
        ComputeNode {
            tenant_id: tenant.to_string(),
            node_id: id.to_string(),
            display_name: None,
            node_kind: "docker".to_string(),
            dispatch_endpoint: "unix:///run/docker.sock".to_string(),
            region: None,
            availability_zone: None,
            architecture: "x86_64".to_string(),
            pool_id: None,
            gpu_count: 0,
            gpu_type: None,
            assurance_capabilities: vec!["container".to_string()],
            capacity_vcpu: 8,
            capacity_memory_mb: 16384,
            capacity_disk_mb: 102400,
            max_units: 4,
            status: status.to_string(),
            last_heartbeat_at: None,
            health_state: None,
            metadata: serde_json::json!({}),
            version: 1,
            created_at: "2026-10-04T00:00:00Z".to_string(),
            updated_at: "2026-10-04T00:00:00Z".to_string(),
            deleted_at: None,
        }
    }

    fn make_allocation(tenant: &str, id: &str, expires: &str) -> ComputeAllocation {
        ComputeAllocation {
            tenant_id: tenant.to_string(),
            allocation_id: id.to_string(),
            consumer_domain: "agents".to_string(),
            consumer_ref: "session.test".to_string(),
            instance_id: None,
            node_id: None,
            requested_target: Some("cloud".to_string()),
            effective_target: "cloud".to_string(),
            allocation_state: "active".to_string(),
            lease_owner: Some("worker-1".to_string()),
            lease_expires_at: Some(expires.to_string()),
            fencing_generation: 0,
            is_current: true,
            version: 1,
            created_at: "2026-10-01T00:00:00Z".to_string(),
            updated_at: "2026-10-01T00:00:00Z".to_string(),
        }
    }

    fn make_provision_request(operation_id: &str, tenant_id: &str) -> ComputeProvisionRequest {
        ComputeProvisionRequest {
            tenant_id: tenant_id.to_owned(),
            subject_id: format!("subject-{tenant_id}"),
            project_id: Some("project-1".to_owned()),
            correlation_id: format!("trace-{operation_id}"),
            task_id: format!("task-{operation_id}"),
            operation_id: operation_id.to_owned(),
            idempotency_key: format!("idempotency-{operation_id}"),
            instance_id: format!("instance-{operation_id}"),
            allocation_id: format!("allocation-{operation_id}"),
            consumer_domain: "custom".to_owned(),
            consumer_ref: format!("deployment-{operation_id}"),
            purpose: "custom".to_owned(),
            provider_type: "docker".to_owned(),
            node_id: None,
            node_kind: Some("docker".to_owned()),
            region: None,
            assurance_level: "container".to_owned(),
            requested_target: Some("in_process".to_owned()),
            vcpu: 2,
            memory_mb: 512,
            disk_mb: 1024,
            image: format!("registry.example/app@sha256:{}", "a".repeat(64)),
            offering_id: None,
            image_id: None,
            availability_zone: None,
            architecture: "x86_64".to_string(),
            gpu_count: 0,
            gpu_type: None,
            tags: serde_json::json!({}),
            command: vec!["serve".to_owned()],
            labels: std::collections::BTreeMap::new(),
            deadline_unix_ms: 1_888_000_000_000,
            lease_expires_at: None,
        }
    }

    #[tokio::test]
    async fn provisioning_selects_capacity_and_enqueues_create_task() {
        let service = ComputeService::new(Arc::new(InMemoryComputeRepository::new()));
        service
            .register_node(make_node("10", "node.1", "active"))
            .await
            .expect("node registration succeeds");

        let request = make_provision_request("operation-provision", "10");
        let provisioned = service
            .provision(request.clone())
            .await
            .expect("provision succeeds");
        assert_eq!(provisioned.instance.state, "pending");
        assert_eq!(provisioned.instance.node_id.as_deref(), Some("node.1"));
        assert_eq!(provisioned.allocation.allocation_state, "allocating");
        assert_eq!(
            provisioned.runtime_task.state,
            RuntimeOperationTaskState::Queued
        );
        assert_eq!(
            provisioned.runtime_task.request.instance_id,
            request.instance_id
        );
        assert_eq!(
            provisioned.runtime_task.request.context.task_id,
            request.task_id
        );
        let crate::runtime_provider::RuntimeOperation::Create(spec) =
            &provisioned.runtime_task.request.operation
        else {
            panic!("provisioning must enqueue a Create operation");
        };
        assert!(spec.disk_bytes.is_none());

        let replay = service
            .provision(request)
            .await
            .expect("idempotent replay succeeds");
        assert_eq!(replay, provisioned);
    }

    #[tokio::test]
    async fn provisioning_rejects_capacity_and_cross_tenant_access() {
        let repo = Arc::new(InMemoryComputeRepository::new());
        let service = ComputeService::new(Arc::clone(&repo) as Arc<dyn ComputeRepository>);
        let mut node = make_node("10", "node.1", "active");
        node.max_units = 1;
        service
            .register_node(node)
            .await
            .expect("node registration succeeds");
        service
            .provision(make_provision_request("operation-first", "10"))
            .await
            .expect("first provisioning succeeds");

        assert!(matches!(
            service
                .provision(make_provision_request("operation-second", "10"))
                .await,
            Err(ComputeRepositoryError::NoCapacity)
        ));
        assert!(matches!(
            service
                .provision(make_provision_request("operation-other-tenant", "20"))
                .await,
            Err(ComputeRepositoryError::NoCapacity)
        ));
    }

    #[tokio::test]
    async fn provisioning_enforces_tenant_and_project_resource_quotas() {
        let repo = Arc::new(InMemoryComputeRepository::new());
        let service = ComputeService::new(Arc::clone(&repo) as Arc<dyn ComputeRepository>);
        let mut node = make_node("10", "node.1", "active");
        node.capacity_vcpu = 16;
        node.capacity_memory_mb = 16384;
        node.capacity_disk_mb = 65536;
        node.max_units = 8;
        service
            .register_node(node)
            .await
            .expect("node registration succeeds");
        service
            .configure_resource_quota(ComputeResourceQuota {
                tenant_id: "10".to_owned(),
                project_id: None,
                max_instances: 2,
                max_vcpu: 4,
                max_memory_mb: 1024,
                max_disk_mb: 2048,
                max_gpu_count: 0,
            })
            .await
            .expect("tenant quota configures");
        service
            .configure_resource_quota(ComputeResourceQuota {
                tenant_id: "10".to_owned(),
                project_id: Some("project-1".to_owned()),
                max_instances: 1,
                max_vcpu: 2,
                max_memory_mb: 512,
                max_disk_mb: 1024,
                max_gpu_count: 0,
            })
            .await
            .expect("project quota configures");

        let first_request = make_provision_request("operation-quota-first", "10");
        let first = service
            .provision(first_request.clone())
            .await
            .expect("first project reservation succeeds");
        assert_eq!(first.instance.project_id.as_deref(), Some("project-1"));
        assert_eq!(first.instance.workspace_ref, None);
        assert_eq!(
            service
                .provision(first_request)
                .await
                .expect("idempotent replay does not consume quota twice"),
            first
        );

        assert!(matches!(
            service
                .provision(make_provision_request("operation-quota-project", "10"))
                .await,
            Err(ComputeRepositoryError::QuotaExceeded)
        ));

        let mut other_project = make_provision_request("operation-quota-other-project", "10");
        other_project.project_id = Some("project-2".to_owned());
        service
            .provision(other_project)
            .await
            .expect("project quota is isolated from another project");

        let mut tenant_exceeded = make_provision_request("operation-quota-tenant", "10");
        tenant_exceeded.project_id = Some("project-3".to_owned());
        assert!(matches!(
            service.provision(tenant_exceeded).await,
            Err(ComputeRepositoryError::QuotaExceeded)
        ));
    }

    #[tokio::test]
    async fn resource_quota_validation_rejects_invalid_scope_and_negative_limits() {
        let service = ComputeService::new(Arc::new(InMemoryComputeRepository::new()));
        let invalid = ComputeResourceQuota {
            tenant_id: "10".to_owned(),
            project_id: Some("  ".to_owned()),
            max_instances: -1,
            max_vcpu: 0,
            max_memory_mb: 0,
            max_disk_mb: 0,
            max_gpu_count: 0,
        };
        assert!(matches!(
            service.configure_resource_quota(invalid).await,
            Err(ComputeRepositoryError::InvalidResourceQuota)
        ));
    }

    #[tokio::test]
    async fn provisioning_rejects_duplicate_consumer_within_the_verified_tenant() {
        let repo = Arc::new(InMemoryComputeRepository::new());
        let service = ComputeService::new(Arc::clone(&repo) as Arc<dyn ComputeRepository>);
        service
            .register_node(make_node("20", "tenant-node", "active"))
            .await
            .expect("tenant node registration succeeds");

        let first = make_provision_request("operation-shared-1", "20");
        service
            .provision(first.clone())
            .await
            .expect("tenant placement succeeds");
        let mut duplicate = make_provision_request("operation-shared-2", "20");
        duplicate.consumer_ref = first.consumer_ref;
        assert!(matches!(
            service.provision(duplicate).await,
            Err(ComputeRepositoryError::ProvisioningConflict)
        ));
    }

    #[tokio::test]
    async fn provisioning_does_not_borrow_a_platform_shared_node() {
        let repo = Arc::new(InMemoryComputeRepository::new());
        let service = ComputeService::new(Arc::clone(&repo) as Arc<dyn ComputeRepository>);
        service
            .register_node(make_node("0", "shared-node", "active"))
            .await
            .expect("shared node registration succeeds");

        let error = service
            .provision(make_provision_request("operation-shared-1", "20"))
            .await
            .expect_err("a tenant must not borrow a platform-shared node");
        assert!(matches!(error, ComputeRepositoryError::NoCapacity));
    }

    #[tokio::test]
    async fn runtime_results_update_provisioned_lifecycle_states() {
        let repo = Arc::new(InMemoryComputeRepository::new());
        let service = ComputeService::new(Arc::clone(&repo) as Arc<dyn ComputeRepository>);
        service
            .register_node(make_node("10", "node.1", "active"))
            .await
            .expect("node registration succeeds");

        let success = service
            .provision(make_provision_request("operation-success", "10"))
            .await
            .expect("provision succeeds");
        let success_claim = repo
            .claim_next_runtime_operation("worker-success")
            .await
            .expect("claim succeeds")
            .expect("claim exists");
        repo.complete_runtime_operation(
            &success_claim,
            RuntimeOperationObservation {
                operation_id: success_claim.request.context.operation_id.clone(),
                instance_id: success_claim.request.instance_id.clone(),
                fencing_generation: success_claim.request.context.fencing_generation,
                provider_instance_id: Some("provider-success".to_owned()),
                outcome: RuntimeOperationOutcome::Applied,
                state: RuntimeObservedState::Created,
                observed_at_unix_ms: 1_888_000_000_001,
                endpoints: Vec::new(),
                metrics: serde_json::Value::Null,
            },
        )
        .await
        .expect("complete succeeds");
        assert_eq!(
            service
                .get_instance("10", &success.instance.instance_id)
                .await
                .expect("instance read succeeds")
                .expect("instance exists")
                .state,
            "running"
        );
        assert_eq!(
            service
                .get_allocation("10", &success.allocation.allocation_id)
                .await
                .expect("allocation read succeeds")
                .expect("allocation exists")
                .allocation_state,
            "active"
        );

        let failure = service
            .provision(make_provision_request("operation-failure", "10"))
            .await
            .expect("second provision succeeds");
        let failure_claim = repo
            .claim_next_runtime_operation("worker-failure")
            .await
            .expect("claim succeeds")
            .expect("claim exists");
        repo.fail_runtime_operation(&failure_claim, RuntimeProviderError::Rejected)
            .await
            .expect("failure commit succeeds");
        assert_eq!(
            service
                .get_instance("10", &failure.instance.instance_id)
                .await
                .expect("instance read succeeds")
                .expect("instance exists")
                .state,
            "failed"
        );
        assert_eq!(
            service
                .get_allocation("10", &failure.allocation.allocation_id)
                .await
                .expect("allocation read succeeds")
                .expect("allocation exists")
                .allocation_state,
            "failed"
        );

        let unknown = service
            .provision(make_provision_request("operation-unknown", "10"))
            .await
            .expect("third provision succeeds");
        let unknown_claim = repo
            .claim_next_runtime_operation("worker-unknown")
            .await
            .expect("claim succeeds")
            .expect("claim exists");
        repo.fail_runtime_operation(&unknown_claim, RuntimeProviderError::OutcomeUnknown)
            .await
            .expect("unknown outcome commit succeeds");
        assert_eq!(
            service
                .get_instance("10", &unknown.instance.instance_id)
                .await
                .expect("instance read succeeds")
                .expect("instance exists")
                .state,
            "pending"
        );
        assert_eq!(
            service
                .get_allocation("10", &unknown.allocation.allocation_id)
                .await
                .expect("allocation read succeeds")
                .expect("allocation exists")
                .allocation_state,
            "allocating"
        );
    }

    #[tokio::test]
    async fn workload_authorization_requires_current_matching_active_create_target() {
        let repo = Arc::new(InMemoryComputeRepository::new());
        let service = ComputeService::new(Arc::clone(&repo) as Arc<dyn ComputeRepository>);
        service
            .register_node(make_node("10", "node.workload", "active"))
            .await
            .expect("node registration succeeds");
        let provisioned = service
            .provision(make_provision_request("operation-workload", "10"))
            .await
            .expect("provision succeeds");
        let task = &provisioned.runtime_task;
        let target = RuntimeWorkloadAuthorizationRequest {
            subject_id: task.request.context.subject_id.clone(),
            project_id: task.request.context.project_id.clone(),
            instance_id: provisioned.instance.instance_id.clone(),
            node_id: provisioned.instance.node_id.clone().expect("node selected"),
            provider_type: task.request.provider_type.clone(),
            provider_instance_id: "provider-workload".to_owned(),
            fencing_generation: task.request.context.fencing_generation,
            deadline_unix_ms: unix_time_millis().saturating_add(60_000),
        };
        assert!(!service
            .authorize_runtime_workload("10", &task.task_id, &task.operation_id, &target)
            .await
            .expect("authorization check succeeds"));

        let claim = repo
            .claim_next_runtime_operation("worker-workload")
            .await
            .expect("claim succeeds")
            .expect("task is queued");
        repo.complete_runtime_operation(
            &claim,
            RuntimeOperationObservation {
                operation_id: claim.request.context.operation_id.clone(),
                instance_id: claim.request.instance_id.clone(),
                fencing_generation: claim.request.context.fencing_generation,
                provider_instance_id: Some(target.provider_instance_id.clone()),
                outcome: RuntimeOperationOutcome::Applied,
                state: RuntimeObservedState::Created,
                observed_at_unix_ms: unix_time_millis(),
                endpoints: Vec::new(),
                metrics: serde_json::Value::Null,
            },
        )
        .await
        .expect("Create task completes");

        assert!(service
            .authorize_runtime_workload("10", &task.task_id, &task.operation_id, &target)
            .await
            .expect("active target authorization succeeds"));

        let mut mismatched_subject = target.clone();
        mismatched_subject.subject_id = "subject-other".to_owned();
        assert!(!service
            .authorize_runtime_workload(
                "10",
                &task.task_id,
                &task.operation_id,
                &mismatched_subject
            )
            .await
            .expect("mismatched subject is rejected"));

        let mut mismatched_project = target.clone();
        mismatched_project.project_id = Some("project-other".to_owned());
        assert!(!service
            .authorize_runtime_workload(
                "10",
                &task.task_id,
                &task.operation_id,
                &mismatched_project
            )
            .await
            .expect("mismatched project is rejected"));

        let mut mismatched_target = target.clone();
        mismatched_target.node_id = "node.other".to_owned();
        assert!(
            !service
                .authorize_runtime_workload(
                    "10",
                    &task.task_id,
                    &task.operation_id,
                    &mismatched_target,
                )
                .await
                .expect("mismatched target is rejected")
        );

        let mut expired_target = target.clone();
        expired_target.deadline_unix_ms = 1;
        assert!(!service
            .authorize_runtime_workload("10", &task.task_id, &task.operation_id, &expired_target)
            .await
            .expect("expired request is rejected"));

        let mut inactive_instance = service
            .get_instance("10", &target.instance_id)
            .await
            .expect("instance read succeeds")
            .expect("instance exists");
        inactive_instance.state = "stopped".to_owned();
        inactive_instance.version += 1;
        service
            .create_instance(inactive_instance)
            .await
            .expect("instance update succeeds");
        assert!(!service
            .authorize_runtime_workload("10", &task.task_id, &task.operation_id, &target)
            .await
            .expect("inactive instance is rejected"));
    }

    #[tokio::test]
    async fn node_registration_and_eligibility() {
        let service = ComputeService::new(Arc::new(InMemoryComputeRepository::new()));

        service
            .register_node(make_node("10", "node.1", "active"))
            .await
            .expect("node registration succeeds");
        service
            .register_node(make_node("10", "node.2", "draining"))
            .await
            .expect("node registration succeeds");

        let eligible = service
            .list_eligible_nodes("10", Some("docker"))
            .await
            .expect("eligible nodes can be listed");
        assert_eq!(eligible.len(), 1);
        assert_eq!(eligible[0].node_id, "node.1");

        // Tenant isolation: another tenant sees nothing.
        let other = service
            .list_eligible_nodes("20", Some("docker"))
            .await
            .expect("other tenant nodes can be listed");
        assert!(other.is_empty());
    }

    #[tokio::test]
    async fn reconcile_expires_lapsed_allocations() {
        let service = ComputeService::new(Arc::new(InMemoryComputeRepository::new()));

        service
            .record_allocation(make_allocation("10", "alloc.1", "2026-10-03T00:00:00Z"))
            .await
            .expect("allocation insert succeeds");

        let reconciled = service
            .reconcile_expired_allocations("10", "2026-10-04T00:00:00Z", 10)
            .await
            .expect("reconciliation succeeds");
        assert_eq!(reconciled, 1);

        let alloc = service
            .get_allocation("10", "alloc.1")
            .await
            .expect("allocation lookup succeeds")
            .expect("allocation exists");
        assert_eq!(alloc.allocation_state, "expired");

        let reconciled_again = service
            .reconcile_expired_allocations("10", "2026-10-04T00:00:00Z", 10)
            .await
            .expect("repeat reconciliation succeeds");
        assert_eq!(reconciled_again, 0);
    }

    #[tokio::test]
    async fn expired_allocation_compare_and_set_does_not_overwrite_a_renewed_lease() {
        let repo = Arc::new(InMemoryComputeRepository::new());
        let service = ComputeService::new(Arc::clone(&repo) as Arc<dyn ComputeRepository>);
        let mut allocation = make_allocation("10", "alloc.renewed", "2026-10-03T00:00:00Z");
        allocation.version = 4;
        repo.upsert_allocation(allocation.clone())
            .await
            .expect("allocation insert succeeds");

        repo.compare_and_set_allocation_state(
            "10",
            "alloc.renewed",
            4,
            "active",
            "2026-10-03T12:00:00Z",
        )
        .await
        .expect("lease renewal succeeds");
        let mut renewed = repo
            .get_allocation("10", "alloc.renewed")
            .await
            .expect("allocation lookup succeeds")
            .expect("allocation exists");
        renewed.lease_expires_at = Some("2026-10-05T00:00:00Z".to_owned());
        repo.upsert_allocation(renewed)
            .await
            .expect("renewed lease persists");

        let reconciled = service
            .reconcile_expired_allocations("10", "2026-10-04T00:00:00Z", 10)
            .await
            .expect("reconciliation succeeds");
        assert_eq!(reconciled, 0);
        let stored = service
            .get_allocation("10", "alloc.renewed")
            .await
            .expect("allocation lookup succeeds")
            .expect("allocation exists");
        assert_eq!(stored.allocation_state, "active");
        assert_eq!(stored.version, 5);
    }

    fn make_offering(tenant: &str, id: &str) -> ComputeOffering {
        ComputeOffering {
            tenant_id: tenant.to_owned(),
            offering_id: id.to_owned(),
            display_name: Some("Small".to_owned()),
            vcpu: 2,
            memory_mb: 512,
            disk_mb: 1024,
            assurance_level: "container".to_owned(),
            unit_basis: "per_hour".to_owned(),
            family: "standard".to_owned(),
            architecture: "x86_64".to_owned(),
            virtualization_type: "container".to_owned(),
            provider_type: "docker".to_owned(),
            node_kind: "docker".to_owned(),
            gpu_count: 0,
            gpu_type: None,
            network_performance: Some("low".to_owned()),
            elastic_scaling_supported: false,
            serverless_supported: false,
            status: "active".to_owned(),
            version: 1,
            created_at: "2026-12-29T00:00:00Z".to_owned(),
            updated_at: "2026-12-29T00:00:00Z".to_owned(),
            deleted_at: None,
        }
    }

    fn make_image(tenant: &str, id: &str, architecture: &str) -> ComputeImage {
        ComputeImage {
            tenant_id: tenant.to_owned(),
            image_id: id.to_owned(),
            display_name: Some("App".to_owned()),
            image_reference: format!("registry.example/app@sha256:{}", "a".repeat(64)),
            provider_type: "docker".to_owned(),
            architecture: architecture.to_owned(),
            os_type: "linux".to_owned(),
            description: None,
            status: "active".to_owned(),
            metadata: serde_json::json!({}),
            version: 1,
            created_at: "2026-12-29T00:00:00Z".to_owned(),
            updated_at: "2026-12-29T00:00:00Z".to_owned(),
            deleted_at: None,
        }
    }

    #[tokio::test]
    async fn run_instance_resolves_catalog_and_replays_deterministic_ids() {
        let repo = Arc::new(InMemoryComputeRepository::new());
        let service = ComputeService::new(Arc::clone(&repo) as Arc<dyn ComputeRepository>);
        service
            .register_node(make_node("10", "node.1", "active"))
            .await
            .expect("node registers");
        service
            .register_offering(make_offering("10", "type-small"))
            .await
            .expect("offering registers");
        service
            .register_image(make_image("10", "img-app", "x86_64"))
            .await
            .expect("image registers");

        let request = RunInstanceRequest {
            tenant_id: "10".to_owned(),
            subject_id: "user-1".to_owned(),
            project_id: None,
            idempotency_key: "launch-1".to_owned(),
            instance_type_id: "type-small".to_owned(),
            image_id: "img-app".to_owned(),
            availability_zone: None,
            node_id: None,
            purpose: Some("custom".to_owned()),
            consumer_domain: Some("custom".to_owned()),
            consumer_ref: None,
            requested_target: Some("in_process".to_owned()),
            command: vec!["serve".to_owned()],
            labels: Default::default(),
            tags: serde_json::json!({"env": "test"}),
            lease_expires_at: None,
            deadline_unix_ms: Some(1_888_000_000_000),
        };
        let launched = service
            .run_instance(request.clone())
            .await
            .expect("launch succeeds");
        assert_eq!(launched.instance.state, "pending");
        assert_eq!(launched.instance.offering_id.as_deref(), Some("type-small"));
        assert_eq!(launched.instance.image_id.as_deref(), Some("img-app"));
        assert_eq!(launched.allocation.allocation_state, "allocating");
        assert_eq!(launched.runtime_task.state, RuntimeOperationTaskState::Queued);
        let replay = service
            .run_instance(request)
            .await
            .expect("replay succeeds");
        assert_eq!(replay, launched);

        let cross_tenant = RunInstanceRequest {
            tenant_id: "20".to_owned(),
            subject_id: "user-20".to_owned(),
            idempotency_key: "launch-20".to_owned(),
            ..default_run_request()
        };
        assert!(matches!(
            service.run_instance(cross_tenant).await,
            Err(ComputeRepositoryError::CatalogUnavailable)
        ));

        let mismatched = RunInstanceRequest {
            idempotency_key: "launch-arm".to_owned(),
            image_id: "img-arm".to_owned(),
            ..default_run_request()
        };
        service
            .register_image(make_image("10", "img-arm", "arm64"))
            .await
            .expect("arm image registers");
        assert!(matches!(
            service.run_instance(mismatched).await,
            Err(ComputeRepositoryError::CatalogUnavailable)
        ));

        let listed = service
            .list_instances(
                "10",
                &ListInstancesFilter {
                    owner: Some("user-1".to_owned()),
                    state: None,
                    availability_zone: None,
                    instance_type_id: Some("type-small".to_owned()),
                    limit: 20,
                    offset: 0,
                },
            )
            .await
            .expect("instances list");
        assert_eq!(listed.1, 1);
        assert_eq!(listed.0[0].instance_id, launched.instance.instance_id);
    }

    #[tokio::test]
    async fn lifecycle_commands_follow_provider_observations_and_guard_state() {
        let repo = Arc::new(InMemoryComputeRepository::new());
        let service = ComputeService::new(Arc::clone(&repo) as Arc<dyn ComputeRepository>);
        service
            .register_node(make_node("10", "node.1", "active"))
            .await
            .expect("node registers");
        service
            .register_offering(make_offering("10", "type-small"))
            .await
            .expect("offering registers");
        service
            .register_image(make_image("10", "img-app", "x86_64"))
            .await
            .expect("image registers");
        let launched = service
            .run_instance(RunInstanceRequest {
                idempotency_key: "launch-lifecycle".to_owned(),
                ..default_run_request()
            })
            .await
            .expect("launch succeeds");
        let instance_id = launched.instance.instance_id.clone();
        let claim = repo
            .claim_next_runtime_operation("worker-create")
            .await
            .expect("claim succeeds")
            .expect("create task queued");
        repo.complete_runtime_operation(
            &claim,
            RuntimeOperationObservation {
                operation_id: claim.request.context.operation_id.clone(),
                instance_id: claim.request.instance_id.clone(),
                fencing_generation: claim.request.context.fencing_generation,
                provider_instance_id: Some("provider-1".to_owned()),
                outcome: RuntimeOperationOutcome::Applied,
                state: RuntimeObservedState::Created,
                observed_at_unix_ms: unix_time_millis(),
                endpoints: Vec::new(),
                metrics: serde_json::Value::Null,
            },
        )
        .await
        .expect("create completes");
        let running = service
            .get_instance("10", &instance_id)
            .await
            .expect("read succeeds")
            .expect("instance exists");
        assert_eq!(running.state, "running");
        assert_eq!(running.provider_instance_id.as_deref(), Some("provider-1"));

        let lifecycle = |action: InstanceLifecycleAction, key: &str, subject: &str| {
            InstanceLifecycleRequest {
                tenant_id: "10".to_owned(),
                subject_id: subject.to_owned(),
                project_id: None,
                instance_id: instance_id.clone(),
                action,
                idempotency_key: key.to_owned(),
                deadline_unix_ms: Some(1_888_000_000_000),
            }
        };
        assert!(matches!(
            service
                .execute_instance_lifecycle(lifecycle(
                    InstanceLifecycleAction::Stop,
                    "stop-other",
                    "user-2",
                ))
                .await,
            Err(ComputeRepositoryError::NotFound)
        ));

        let stop = service
            .execute_instance_lifecycle(lifecycle(
                InstanceLifecycleAction::Stop,
                "stop-1",
                "user-1",
            ))
            .await
            .expect("stop accepted");
        assert_eq!(stop.instance.state, "stopping");
        assert_eq!(stop.instance.state_reason.as_deref(), Some("stop_requested"));
        assert_eq!(stop.runtime_task.request.operation, RuntimeOperation::Stop);
        let stop_replay = service
            .execute_instance_lifecycle(lifecycle(
                InstanceLifecycleAction::Stop,
                "stop-1",
                "user-1",
            ))
            .await
            .expect("stop replay succeeds");
        assert_eq!(stop_replay.runtime_task.operation_id, stop.runtime_task.operation_id);
        let stop_claim = repo
            .claim_next_runtime_operation("worker-stop")
            .await
            .expect("claim succeeds")
            .expect("stop task queued");
        repo.complete_runtime_operation(
            &stop_claim,
            RuntimeOperationObservation {
                operation_id: stop_claim.request.context.operation_id.clone(),
                instance_id: stop_claim.request.instance_id.clone(),
                fencing_generation: stop_claim.request.context.fencing_generation,
                provider_instance_id: Some("provider-1".to_owned()),
                outcome: RuntimeOperationOutcome::Applied,
                state: RuntimeObservedState::Paused,
                observed_at_unix_ms: unix_time_millis(),
                endpoints: Vec::new(),
                metrics: serde_json::Value::Null,
            },
        )
        .await
        .expect("stop completes");
        let stopped = service
            .get_instance("10", &instance_id)
            .await
            .expect("read succeeds")
            .expect("instance exists");
        assert_eq!(stopped.state, "stopped");

        assert!(matches!(
            service
                .execute_instance_lifecycle(lifecycle(
                    InstanceLifecycleAction::Stop,
                    "stop-invalid",
                    "user-1",
                ))
                .await,
            Err(ComputeRepositoryError::InvalidInstanceState)
        ));
        let start = service
            .execute_instance_lifecycle(lifecycle(
                InstanceLifecycleAction::Start,
                "start-1",
                "user-1",
            ))
            .await
            .expect("start accepted");
        assert_eq!(start.instance.state, "pending");
        assert_eq!(start.instance.state_reason.as_deref(), Some("start_requested"));
        let start_claim = repo
            .claim_next_runtime_operation("worker-start")
            .await
            .expect("claim succeeds")
            .expect("start task queued");
        repo.complete_runtime_operation(
            &start_claim,
            RuntimeOperationObservation {
                operation_id: start_claim.request.context.operation_id.clone(),
                instance_id: start_claim.request.instance_id.clone(),
                fencing_generation: start_claim.request.context.fencing_generation,
                provider_instance_id: Some("provider-1".to_owned()),
                outcome: RuntimeOperationOutcome::Applied,
                state: RuntimeObservedState::Running,
                observed_at_unix_ms: unix_time_millis(),
                endpoints: Vec::new(),
                metrics: serde_json::Value::Null,
            },
        )
        .await
        .expect("start completes");
        let reboot = service
            .execute_instance_lifecycle(lifecycle(
                InstanceLifecycleAction::Reboot,
                "reboot-1",
                "user-1",
            ))
            .await
            .expect("reboot accepted");
        assert_eq!(reboot.instance.state_reason.as_deref(), Some("reboot_requested"));
        let reboot_claim = repo
            .claim_next_runtime_operation("worker-reboot")
            .await
            .expect("claim succeeds")
            .expect("reboot task queued");
        repo.complete_runtime_operation(
            &reboot_claim,
            RuntimeOperationObservation {
                operation_id: reboot_claim.request.context.operation_id.clone(),
                instance_id: reboot_claim.request.instance_id.clone(),
                fencing_generation: reboot_claim.request.context.fencing_generation,
                provider_instance_id: Some("provider-1".to_owned()),
                outcome: RuntimeOperationOutcome::Applied,
                state: RuntimeObservedState::Running,
                observed_at_unix_ms: unix_time_millis(),
                endpoints: Vec::new(),
                metrics: serde_json::Value::Null,
            },
        )
        .await
        .expect("reboot completes");
        let rebooted = service
            .get_instance("10", &instance_id)
            .await
            .expect("read succeeds")
            .expect("instance exists");
        assert_eq!(rebooted.state_reason.as_deref(), Some("rebooted"));

        let mut protected = rebooted.clone();
        protected.termination_protection = true;
        protected.version += 1;
        service
            .create_instance(protected)
            .await
            .expect("protection persists");
        assert!(matches!(
            service
                .execute_instance_lifecycle(lifecycle(
                    InstanceLifecycleAction::Terminate,
                    "terminate-protected",
                    "user-1",
                ))
                .await,
            Err(ComputeRepositoryError::InvalidInstanceState)
        ));
        let mut unprotected = service
            .get_instance("10", &instance_id)
            .await
            .expect("read succeeds")
            .expect("instance exists");
        unprotected.termination_protection = false;
        unprotected.version += 1;
        service
            .create_instance(unprotected)
            .await
            .expect("protection clears");
        let terminate = service
            .execute_instance_lifecycle(lifecycle(
                InstanceLifecycleAction::Terminate,
                "terminate-1",
                "user-1",
            ))
            .await
            .expect("terminate accepted");
        assert_eq!(terminate.instance.state, "shutting_down");
        assert_eq!(
            terminate.runtime_task.request.operation,
            RuntimeOperation::Delete
        );
        let terminate_claim = repo
            .claim_next_runtime_operation("worker-terminate")
            .await
            .expect("claim succeeds")
            .expect("terminate task queued");
        repo.complete_runtime_operation(
            &terminate_claim,
            RuntimeOperationObservation {
                operation_id: terminate_claim.request.context.operation_id.clone(),
                instance_id: terminate_claim.request.instance_id.clone(),
                fencing_generation: terminate_claim.request.context.fencing_generation,
                provider_instance_id: Some("provider-1".to_owned()),
                outcome: RuntimeOperationOutcome::Applied,
                state: RuntimeObservedState::Dead,
                observed_at_unix_ms: unix_time_millis(),
                endpoints: Vec::new(),
                metrics: serde_json::Value::Null,
            },
        )
        .await
        .expect("terminate completes");
        let terminated = service
            .get_instance("10", &instance_id)
            .await
            .expect("read succeeds")
            .expect("instance exists");
        assert_eq!(terminated.state, "terminated");
        assert_eq!(terminated.state_reason.as_deref(), Some("terminated"));
        assert!(terminated.terminated_at.is_some());
        assert_eq!(
            service
                .get_allocation("10", &launched.allocation.allocation_id)
                .await
                .expect("allocation read succeeds")
                .expect("allocation exists")
                .allocation_state,
            "released"
        );
    }

    fn default_run_request() -> RunInstanceRequest {
        RunInstanceRequest {
            tenant_id: "10".to_owned(),
            subject_id: "user-1".to_owned(),
            project_id: None,
            idempotency_key: "launch-default".to_owned(),
            instance_type_id: "type-small".to_owned(),
            image_id: "img-app".to_owned(),
            availability_zone: None,
            node_id: None,
            purpose: None,
            consumer_domain: None,
            consumer_ref: None,
            requested_target: None,
            command: Vec::new(),
            labels: Default::default(),
            tags: serde_json::json!({}),
            lease_expires_at: None,
            deadline_unix_ms: Some(1_888_000_000_000),
        }
    }
}
